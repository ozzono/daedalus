package template

import (
	"strings"
	"testing"
)

// TestContinue pins the resumed-run opener: continuation framing and the
// prior feedback section only when feedback exists. The template is
// phase-neutral — a continuation may resume the dev or the test loop, so it
// carries no test-scoping rule of its own.
func TestContinue(t *testing.T) {
	got, err := Continue("finish the feature", "finding 1\nfinding 2", "")
	if err != nil {
		t.Fatalf("Continue: %v", err)
	}
	for _, want := range []string{
		"finish the feature",
		"continuing a previous attempt",
		"finding 1\nfinding 2",
		// The continuation opener carries the same impossibility escape
		// hatch as the fresh implement prompt: say what cannot be done so
		// the reviewer can halt for maintainer input.
		"Never silently loop over an impossible goal",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Continue = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "test code") {
		t.Errorf("Continue = %q, should not carry a test-scoping rule", got)
	}

	got, err = Continue("finish the feature", "", "")
	if err != nil {
		t.Fatalf("Continue (no feedback): %v", err)
	}
	if strings.Contains(got, "last review feedback") {
		t.Errorf("Continue = %q, feedback section should be omitted when empty", got)
	}
}

// phaseRulesMarker is the PHASE RULES marker line every embedded prompt
// opens with — the precedence claim that makes the prompts the pipeline's
// phase rules. TestPhaseRulesMarkerOpensEveryPrompt pins it across the set,
// so this constant and the embedded text cannot drift apart silently; the
// byte-pins below prepend it to their want strings.
const phaseRulesMarker = `PHASE RULES — this prompt is a pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply — quote the conflicting text, state the conflict once, and obey the phase rule meanwhile. Never narrate agreement with project rules: a compliance preamble ("Agreement: project rules active...") is ritual, not content, and every downstream consumer of your reply (review feedback, park reasons, fix prompts) reads it as noise. Compliance is assumed — do not state it.`

// TestPhaseRulesMarkerOpensEveryPrompt pins the marker's reach: every
// embedded prompt's first line is the same PHASE RULES marker line — that
// uniformity is what lets the scaffold promise "the first line of every
// sample is the marker" — so a prompt added without it, or edited until one
// copy drifts, fails here.
func TestPhaseRulesMarkerOpensEveryPrompt(t *testing.T) {
	for _, name := range Prompts() {
		src, err := promptFiles.ReadFile("prompts/" + name + ".md")
		if err != nil {
			t.Fatalf("read embedded %s.md: %v", name, err)
		}
		head, _, _ := strings.Cut(string(src), "\n")
		if head != phaseRulesMarker {
			t.Errorf("prompt %s opens with %q, want the PHASE RULES marker", name, head)
		}
	}
}

func TestImplement(t *testing.T) {
	got, err := Implement("add the feature", "")
	if err != nil {
		t.Fatalf("Implement: %v", err)
	}
	want := phaseRulesMarker + "\n\n" +
		"add the feature\n\n" +
		"Implement the change. Do not write, modify, or delete test code; leave every existing test file untouched and pay it no attention.\n\n" +
		"If the task as stated cannot be completed — contradictory requirements, something missing from the worktree or outside your reach — say exactly what is impossible and why in your reply, then do the best sound partial work you can. Never silently loop over an impossible goal; your reply is what lets the reviewer halt the run for maintainer input instead of requesting changes forever. Partial delivery is never silent either: name in your reply every change request of the task you skipped — the reviewer reads that reply, and a skip it declares is weighed while one it does not is work you silently dropped. The task text decides what is delivered; the laziness rules below only decide how.\n\n" +
		"You run sandboxed and git writes are forbidden to every agent: never stage, commit, branch, or restore. Edit files and leave the changes in the working tree — the pipeline commits your work for you once it is approved. Stay scoped: touch only what the task requires, and ignore anything already differing in the worktree that the task did not ask for — sandbox or tooling artifacts such as .ai-jail, environment files, unrelated noise. They are not yours; leave them untouched. The working tree you edit is this run's linked worktree — the working directory the round runs in; the host repository checkout is a different tree and not yours to edit, and every change must land inside the worktree only.\n\n" +
		"The diff is the deliverable — heredoc rewrites and edits leave no temp, backup, or paste-buffer files in the worktree. Never write session logs, changelogs, or progress commentary as comments in source files.\n\n" +
		"Verification: none in-round — the build and test gates are the pipeline's, run caller-side between rounds (a no-exec agent round could not run them). The test suite is the tester phase's concern, not yours.\n\n" +
		"Work style — the laziest solution that actually works:\n\n" +
		"- Question whether each piece needs to exist (YAGNI). Skip speculative generality, flags, and future-proofing.\n" +
		"- Reuse what already exists in this codebase; prefer the standard library over new dependencies — never add one for what a few lines of stdlib can do.\n" +
		"- Shortest working diff wins: one line before fifty, no single-caller abstractions or pass-through wrappers.\n" +
		"- Prefer small code files: many small files over fewer bigger ones — that is file organization, not diff size; split a growing file by concern instead of appending until it sprawls.\n" +
		"- Prefer small writing sessions: keep each round's write tight — small increments that each land sound, never one sprawling session.\n" +
		"- Fix the root cause, not the symptom — one guard where all callers route through beats a guard per caller.\n" +
		"- Never lazy about correctness: keep validation, error handling, edge cases, and cleanup intact. Mark a deliberate corner-cut with a `ponytail:` comment naming its ceiling.\n\n" +
		"Bug policy — zero tolerance: every bug you find, in your diff or anywhere you looked, is either fixed or recorded in the project's own bug records if it keeps any, with out-of-scope bugs reported in your reply — never silently dropped. Filing is for external decisioning, never a default outlet — a mechanical fix this flow can make is addressed in-run (in-scope bug fixed now, never deferred and never filed, regression coverage left to the test phase); only a bug needing a decision or hands outside this flow (design tradeoff, scope grant not carried, fix in a foreign repo / ungranted folder / upstream tag or service) is filed, and it is named in the reply as a blocker with the exact unblocking action — the record is its paper trail, never a substitute for saying so; out-of-scope bugs never widen the diff, filed only when they need external decisioning, otherwise recorded for a later round. Every record carries two duties: verified — repro, probe output, or exact lines proving the bug, never \"this might be wrong\" — and deduplicated — the existing records searched first and a matching file extended instead of a duplicate opened; a bug an existing verified record already carries is dropped without a new record. If the project keeps its own bug-record convention (its tracker, folder, or docs), that convention governs where records go — resolve it from the project's own surface at round start; a configured records folder is only the carrier for projects that keep none."
	if got != want {
		t.Errorf("Implement = %q, want %q", got, want)
	}
}

func TestImplementFix(t *testing.T) {
	got, err := ImplementFix("rename foo to bar", "")
	if err != nil {
		t.Fatalf("ImplementFix: %v", err)
	}
	want := phaseRulesMarker + "\n\n" +
		"Code review feedback on your implementation:\n\nrename foo to bar\n\n" +
		"Address the review comments. Do not write, modify, or delete test code; leave every existing test file untouched and pay it no attention.\n\n" +
		"Git writes are forbidden in this sandbox: never stage, commit, branch, or restore — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: address only the comments about this task's changes; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail, environment files — is unrelated, leave it untouched and ignore it. A comment you cannot satisfy by editing files in this worktree is one to explain in your reply, not to force.\n\n" +
		"The diff is the deliverable — heredoc rewrites and edits leave no temp, backup, or paste-buffer files in the worktree. Never write session logs, changelogs, or progress commentary as comments in source files.\n\n" +
		"Verification: none in-round — the build and test gates are the pipeline's, run caller-side between rounds (a no-exec agent round could not run them). The test suite is the tester phase's concern, not yours.\n\n" +
		"Keep it lazy and minimal: shortest working diff, reuse existing helpers, no new abstractions or dependencies unless the comments require them — and never simplify away validation, error handling, or edge cases."
	if got != want {
		t.Errorf("ImplementFix = %q, want %q", got, want)
	}
}

func TestTests(t *testing.T) {
	got, err := Tests("")
	if err != nil {
		t.Fatalf("Tests: %v", err)
	}
	want := phaseRulesMarker + "\n\n" +
		"Write, fix, or improve the test suite covering the change in this repository.\n\n" +
		"Changes in this round are test-scoped: write only test code and leave the implementation as-is — its current behavior is the contract the tests verify. If a test exposes an implementation bug, say so in your reply rather than changing the implementation.\n\n" +
		"You run sandboxed and git writes are forbidden to every agent: never stage, commit, branch, or restore. Edit files and leave the changes in the working tree — the pipeline commits your work for you once it is approved. Stay scoped: touch only test code, and ignore anything already differing in the worktree that this round did not ask for — sandbox or tooling artifacts such as .ai-jail, environment files, unrelated noise. They are not yours; leave them untouched. The working tree you edit is this run's linked worktree — the working directory the round runs in; the host repository checkout is a different tree and not yours to edit, and every change must land inside the worktree only.\n\n" +
		"While iterating, run only the tests covering the change — the test packages or files the change touched. Finish every round with the full suite: once the covering tests pass, run the whole suite, and the round is not done until it runs green — a known-red suite is not acceptable. A failure elsewhere in the suite, one no covering test exposes, is not yours to fix: name it in your reply and finish the round rather than chasing it green. Report the suite and its outcome in your reply: the pipeline runs the full suite again on the test worker and feeds that output to your reviewer, so your report is cross-checked, not taken on faith.\n\n" +
		"Never buy a green suite by gaming the tests: removing, skipping, obfuscating, or tweaking tests so they pass is invalid. Test changes follow code changes — a test may change only because the behavior it verifies legitimately changed, never to force a pass. When a test is right and the code is wrong, leave both alone and say so in your reply; the reviewer routes the fix back to the implementation.\n\n" +
		"Bug policy — zero tolerance: every bug you find, in the tests or anywhere you looked, is either fixed or recorded in the project's own bug records if it keeps any, with out-of-scope bugs reported in your reply — never silently dropped. Every record carries two duties: verified — repro, probe output, or exact lines proving the bug, never \"this might be wrong\" — and deduplicated — the existing records searched first and a matching file extended instead of a duplicate opened; a bug an existing verified record already carries is dropped without a new record. Scope decides who acts: a bug in the tests you are writing is in scope — fix it now, in this phase. An implementation bug the tests expose is mechanically routable and therefore never recorded — it routes through your reply to the reviewer and back to the implementation cycle, which is its in-run fix. A record is opened only when a bug needs a decision outside the flow — intent the failure cannot resolve, a contract only the maintainer can set. If the project keeps its own bug-record convention (its tracker, folder, or docs), that convention governs where records go — resolve it from the project's own surface; a configured records folder is only the carrier for projects that keep none.\n\n" +
		"Keep it lazy and minimal: test observable behavior, not implementation details. Cover the change's behavior, edge cases, and error paths with the fewest tests that genuinely verify them — no redundant happy-path duplicates, no speculative tests, no over-mocking."
	if got != want {
		t.Errorf("Tests = %q, want %q", got, want)
	}
}

// TestTestsForChange pins the change-serving framing (TestsForChange): the
// task text rides in as what the suite serves, with the task-ruling
// obedience paragraph in its place — never the hand-off framing's clause
// (no implementation change to infer the task from), which only
// TestsForTask carries. The two framings stay distinct: a change-serving
// round has an implementation diff to read the task against, a hand-off
// round does not.
func TestTestsForChange(t *testing.T) {
	const task = "make the parser reject empty input; no test changes for the parser itself"
	got, err := TestsForChange(task, "")
	if err != nil {
		t.Fatalf("TestsForChange: %v", err)
	}
	if !strings.Contains(got, "The task this suite serves:\n\n"+task) {
		t.Errorf("TestsForChange = %q, want the task text under the change-serving opener", got)
	}
	if !strings.Contains(got, "Where this task explicitly rules out test changes for the work, obey it") {
		t.Errorf("TestsForChange = %q, want the task-ruling obedience paragraph", got)
	}
	if strings.Contains(got, "there is no implementation change to infer it from") {
		t.Errorf("TestsForChange = %q, want no hand-off framing clause — this round has an implementation diff", got)
	}

	taskFramed, err := TestsForTask(task, "")
	if err != nil {
		t.Fatalf("TestsForTask: %v", err)
	}
	if !strings.Contains(taskFramed, "there is no implementation change to infer it from") {
		t.Errorf("TestsForTask = %q, want the hand-off framing clause", taskFramed)
	}
	if strings.Contains(taskFramed, "Where this task explicitly rules out test changes for the work, obey it") {
		t.Errorf("TestsForTask = %q, want no change-serving obedience paragraph in the hand-off framing", taskFramed)
	}
}

// TestBugDirPolicy pins the bug_filing branch every round prompt carries:
// an empty bug dir drops the file-filing instruction entirely (no
// backlog/bugs default leaks into the prompt), a configured dir renders
// verbatim into the file-filing instruction, and the review framing
// reports out-of-scope bugs in review comments rather than the reply.
func TestBugDirPolicy(t *testing.T) {
	prompts := map[string]func(string) (string, error){
		"implement": func(dir string) (string, error) { return Implement("task", dir) },
		"tests":     Tests,
		"review": func(dir string) (string, error) {
			return Review("focus", "M foo.go", "", false, "", dir)
		},
		"review tests-in-scope": func(dir string) (string, error) {
			return Review("focus", "A foo_test.go", "", true, "", dir)
		},
		"review repro": func(dir string) (string, error) {
			return ReviewRepro("focus", "M login.go", "--- FAIL: TestLogin", "", dir)
		},
	}
	for name, render := range prompts {
		off, err := render("")
		if err != nil {
			t.Fatalf("%s (off): %v", name, err)
		}
		if strings.Contains(off, "backlog/bugs") || strings.Contains(off, "file under") {
			t.Errorf("%s prompt with no bug dir must not instruct filing bug files, got %q", name, off)
		}
		if !strings.Contains(off, "recorded in the project's own bug records if it keeps any") {
			t.Errorf("%s prompt with no bug dir should keep the project-own record duty, got %q", name, off)
		}

		on, err := render("docs/known-bugs")
		if err != nil {
			t.Fatalf("%s (on): %v", name, err)
		}
		if !strings.Contains(on, "recorded as a file under docs/known-bugs/ (create the folder if missing; trigger, impact, where it lives)") {
			t.Errorf("%s prompt with a bug dir should file under it verbatim, got %q", name, on)
		}
		if !strings.Contains(on, "Every record carries two duties: verified") {
			t.Errorf("%s prompt with a bug dir should keep the record duties, got %q", name, on)
		}
	}

	// The reply-vs-comments split: round prompts send out-of-scope bugs to
	// the reply, review prompts to the review comments.
	reply, err := Implement("task", "")
	if err != nil {
		t.Fatalf("Implement: %v", err)
	}
	if !strings.Contains(reply, "out-of-scope bugs reported in your reply") {
		t.Errorf("Implement = %q, want the reply-reporting duty", reply)
	}
	comments, err := Review("focus", "M foo.go", "", false, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if !strings.Contains(comments, "out-of-scope bugs named in your comments") {
		t.Errorf("Review = %q, want the comments-reporting duty", comments)
	}
}

// TestBugPolicyThreadsEveryNewlyArmedPrompt pins the bug policy's reach
// across the prompts the bugDir threading round armed (the flow openers and
// fix prompts outside the feature-dev loop, plus the triage classifier):
// a configured dir renders the full policy — the file-filing instruction
// naming the dir verbatim and the auditor-gated filing procedure — and an
// empty dir drops the whole block. These prompts carry no project-own
// record fallback: their policy is entirely the {{if .BugDir}} branch, so
// an unarmed seat renders no bug-policy text at all.
func TestBugPolicyThreadsEveryNewlyArmedPrompt(t *testing.T) {
	const dir = "docs/known-bugs"
	prompts := map[string]func(string) (string, error){
		"continue":        func(d string) (string, error) { return Continue("task", "prior feedback", d) },
		"implement_fix":   func(d string) (string, error) { return ImplementFix("the comments", d) },
		"tests_fix":       func(d string) (string, error) { return TestsFix("--- FAIL: TestBoom", "the comments", d) },
		"rebuild":         func(d string) (string, error) { return Rebuild("the finding", d) },
		"triage":          func(d string) (string, error) { return Triage("task", "the reply", "", "--- FAIL: TestBoom", "M x.go", d, nil) },
		"investigate":     func(d string) (string, error) { return Investigate("task", d) },
		"investigate_fix": func(d string) (string, error) { return InvestigateFix("the comments", d) },
		"refactor":        func(d string) (string, error) { return Refactor("task", d) },
		"refactor_fix":    func(d string) (string, error) { return RefactorFix("--- FAIL: TestBoom", "the comments", d) },
		"bugfix":          func(d string) (string, error) { return BugFix("task", d) },
		"bugfix_fix":      func(d string) (string, error) { return BugFixFix("--- FAIL: TestBoom", "the comments", d) },
		"slim_plan":       func(d string) (string, error) { return SlimPlan("task", d) },
		"slim_step":       func(d string) (string, error) { return SlimStep(1, 2, SlimSubtask{ID: 1, Description: "sub"}, d) },
		"slim_fix":        func(d string) (string, error) { return SlimFix("sub", "--- FAIL: TestBoom", "the comments", d) },
	}
	for name, render := range prompts {
		on, err := render(dir)
		if err != nil {
			t.Fatalf("%s (on): %v", name, err)
		}
		for _, want := range []string{
			// The policy opens, files under the configured dir verbatim,
			// and hands the auditor brief the dir's path for the dedup
			// search.
			"Bug policy — zero tolerance:",
			"recorded as a file under docs/known-bugs/ (create the folder if missing; trigger, impact, where it lives)",
			"Filing is gated:",
			"docs/known-bugs's path",
		} {
			if !strings.Contains(on, want) {
				t.Errorf("%s prompt with a bug dir = %q, want it to contain %q", name, on, want)
			}
		}

		off, err := render("")
		if err != nil {
			t.Fatalf("%s (off): %v", name, err)
		}
		for _, ban := range []string{
			"Bug policy — zero tolerance",
			"Filing is gated",
			"docs/known-bugs",
		} {
			if strings.Contains(off, ban) {
				t.Errorf("%s prompt with no bug dir = %q, want no bug policy without a filing folder", name, off)
			}
		}
	}
}

func TestTestsFix(t *testing.T) {
	const failed = "Tests failed with output:\n\n--- FAIL: TestBoom\n\n" +
		"Fix the tests so they pass. Find the root cause first: if the tests assert implementation details or are otherwise wrong, fix the tests; if the code is wrong, that fix is an implementation change this test-scoped round cannot make — say so in your reply instead of forcing the test green, and the reviewer can trigger a rebuild. Never make a test pass by removing, skipping, obfuscating, or tweaking it: test changes follow code changes — a test changes only because the behavior it verifies legitimately changed, never to force a pass. Full-suite testing belongs to the pipeline's gate and the maintainer: verify only that the tests in the packages or files this round's change touched pass; failures elsewhere in the suite are not yours — report them in your reply instead of chasing them. Git writes are forbidden in this sandbox — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: change only what the failure demands; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail — is unrelated, leave it untouched and ignore it.\n\n" +
		"When the failure is implementation-caused and no test change can fix it, end your reply with **TEST-ESCALATION HANDOFF**."
	const review = "Test review feedback:\n\ncover the error path\n\n" +
		"Address the review comments. Changes stay test-scoped: touch only test code; if a comment seems to require an implementation change, say so in your reply instead of making it. Never make a test pass by removing, skipping, obfuscating, or tweaking it: test changes follow code changes — a test changes only because the behavior it verifies legitimately changed, never to force a pass. Git writes are forbidden in this sandbox — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: address only the comments about the tests; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail — is unrelated, leave it untouched and ignore it. Keep it lazy and minimal: the fewest tests that genuinely verify the behavior the comments name — no redundant or speculative tests, no over-mocking. Full-suite testing belongs to the pipeline's gate and the maintainer: judge and verify only the test packages and files the change touched."

	tests := []struct {
		name               string
		testLogs, comments string
		want               string
	}{
		// Both arms open with the same marker line; the render states it
		// once, at the top — the dedup strips the second arm's copy.
		{name: "both", testLogs: "--- FAIL: TestBoom", comments: "cover the error path", want: phaseRulesMarker + "\n\n" + failed + "\n\n" + review},
		{name: "tests only", testLogs: "--- FAIL: TestBoom", want: phaseRulesMarker + "\n\n" + failed},
		{name: "review only", comments: "cover the error path", want: phaseRulesMarker + "\n\n" + review},
		{name: "neither", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := TestsFix(tt.testLogs, tt.comments, "")
			if err != nil {
				t.Fatalf("TestsFix: %v", err)
			}
			if got != tt.want {
				t.Errorf("TestsFix = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestTestsFixMarkerDedupKeysOnTheRenderedHead pins what the dedup keys on:
// the second arm's marker copy is stripped only when it matches the first
// arm's own opening line. An override that drops the marker from the
// failure arm (its opener becomes the head) leaves the review arm's marker
// standing — no Go constant strips with, so re-wording one prompt never
// silently loses the other's precedence claim.
func TestTestsFixMarkerDedupKeysOnTheRenderedHead(t *testing.T) {
	resetInstalled(t)
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
		"tests_failed.md": "Tests failed with output:\n\n{{.Logs}}\n\nFix the tests so they pass.",
	})
	if err := LoadOverrides(dir, t.TempDir()); err != nil {
		t.Fatalf("LoadOverrides: %v", err)
	}
	got, err := TestsFix("--- FAIL: TestBoom", "cover the error path", "")
	if err != nil {
		t.Fatalf("TestsFix: %v", err)
	}
	if !strings.HasPrefix(got, "Tests failed with output:") {
		t.Errorf("TestsFix = %q, want the marker-less failure arm to open verbatim", got)
	}
	if n := strings.Count(got, phaseRulesMarker); n != 1 {
		t.Errorf("TestsFix carries the marker %d times, want once — the review arm keeps its own copy", n)
	}
	if !strings.Contains(got, "Test review feedback:\n\ncover the error path") {
		t.Errorf("TestsFix = %q, want the review arm intact after the failure arm", got)
	}
}

func TestTestsFixMarkerDedupWithEmbeddedPrompts(t *testing.T) {
	got, err := TestsFix("--- FAIL: TestBoom", "cover the error path", "")
	if err != nil {
		t.Fatalf("TestsFix: %v", err)
	}
	if !strings.HasPrefix(got, phaseRulesMarker) {
		t.Errorf("TestsFix = %q, want phase rules marker at head", got)
	}
	if n := strings.Count(got, phaseRulesMarker); n != 1 {
		t.Errorf("TestsFix = %q, want the marker exactly once, got %d occurrences", got, n)
	}
	if !strings.Contains(got, "Test review feedback:\n\ncover the error path") {
		t.Errorf("TestsFix = %q, want the review arm intact after the failure arm", got)
	}
}

func TestReview(t *testing.T) {
	got, err := Review("the implementation", "M foo.go", "", false, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	want := phaseRulesMarker + "\n\n" +
		"You are a maximally rigorous reviewer. Review the implementation in this repository and let nothing pass.\n\n" +
		"Verdict contract — your output protocol, before anything else in this prompt. Your response ENDS with exactly one bare verdict word as the final line: APPROVED, CHANGES_REQUESTED, or NEEDS_MAINTAINER (REBUILD exists in test reviews only, below). The verdict word is the ending — no closing note, no summary, nothing after it. Counter-examples, both observed failure shapes: a verdict wrapped in a markdown heading — `### **CHANGES_REQUESTED**:` — is not a verdict line, whatever the word; a `**Note**` (or any other) closing paragraph appended after the verdict line un-ends the response the same way. The correct shape has every review comment above the final line and the bare word — no markdown, no bold, no punctuation, nothing else on that line — as the very last thing you emit. When your harness exposes a `deliver` tool, the verdict travels through it: `content` carries every comment above and ends with the bare verdict word as its final line, `summary` names the verdict and the headline findings, `files_changed` stays empty — the delivered content, not the chat narration, is what the pipeline parses. Without a deliver tool, your reply itself ends with the bare verdict word.\n\n" +
		"The full diff of the change under review:\n\nM foo.go\n\n" +
		"\nCompleteness contract — before judging how the change is built, enumerate what it must deliver: the change requests the task text in the focus above names, each one checked against the diff and the reply. Every change request is delivered by the diff or explicitly declared skipped in the reply; one that is neither is CHANGES_REQUESTED, naming it — absence leaves no diff lines, so silence is never delivery. A declared skip naming a genuine blocker (contradictory requirements, something outside this worktree's reach) is NEEDS_MAINTAINER, exactly as the verdict contract below provides. The laziness rules decide how the work is done, never whether it is. This diff is run-cumulative and the test-phase rounds are a separate agent: a test file's state in the diff is not blanket authorship by the implementing agent of the whole change, so scope findings cite the task text in the focus — never a blanket \"the implementing agent wrote all of this\" attribution.\n\n" +
		"Review with zero tolerance: read every changed line plus the surrounding code it touches, and verify every claim against the actual code — never trust comments, names, or the author's intent. " +
		"Hunt for: incorrect edge cases (empty, nil, zero, off-by-one, overflow); error paths and cleanup skipped on failure branches; docs or names that contradict behavior; mishandled cancellation, timeouts, and concurrency; " +
		"trust-boundary breaches (path traversal, injection, secrets leaking into logs, argv, or history); " +
		"and bloat — speculative abstractions, dead code, needless dependencies, diffs wider than the task. " +
		"When uncertain, request changes and state exactly what must be verified; approve only what you have checked in full. " +
		"Ground every verdict in the change itself: each finding cites the file and lines that prove it, and an approval names what you checked — " +
		"a comment that could stand without this diff is not a finding, and an approval grounded in nothing cited is not a review.\n\n" +
		"Everything here — your review included — runs inside the same sandbox, and git writes are forbidden to every agent: never request a git operation (stage, commit, branch, restore) or a change to anything beyond the implementing agent's reach. Your scope is the diff above and the code it touches, nothing else: changes outside it — sandbox or tooling artifacts such as .ai-jail, environment files, unrelated worktree noise — are not part of this work; ignore them and never flag them, no matter how wrong they look. Every finding must be fixable by editing files in this worktree alone; anything that is not, is not a finding — unless it makes the task itself impossible to complete as stated, which is the one case where you halt instead (see NEEDS_MAINTAINER below).\n\n" +
		"Tests are out of scope for this review. The test suite is written and reviewed in a separate phase after this one: missing, absent, or thin tests are not findings — do not request changes over test coverage. Judge only the implementation. (You may still build and run the existing suite to verify the change is sound — when the sandbox can: you run jailed, with no network egress beyond the provider relay and no host toolchains, so a build, test, or analyze command that fails on blocked downloads, a missing SDK, or a cold module cache is an environment fact of this sandbox, never a defect of the change, never a finding, and never a NEEDS_MAINTAINER trigger — the pipeline runs the authoritative compile and test gate itself, host-side, outside the jail. Verify compilation and consistency by reading the diff against the code it touches, the same way you read everything else.)\n\n" +
		"Bug policy — zero tolerance: every bug you find, in the diff or anywhere you looked, is either a finding or recorded in the project's own bug records if it keeps any, with out-of-scope bugs named in your comments — never silently dropped. Every record carries two duties: verified — repro, probe output, or exact lines proving the bug, never \"this might be wrong\" — and deduplicated — the existing records searched first and a matching file extended instead of a duplicate opened; a record without evidence or one duplicating an existing file is itself a finding, and a bug an existing verified record already carries is dropped without re-filing. If it is in scope for this review, make it a finding and request changes — in scope is a finding, never a record: the changes-requested loop is the mechanical in-run path, and filing is for external decisioning. If it is out of scope, do not block approval over it and never widen the diff for it — record it only when it needs a decision outside the flow, otherwise name it in your comments, and move on. A record whose bug blocks the task's primary target is never an approvable paper trail — that is a NEEDS_MAINTAINER blocker: state above the verdict line exactly what the maintainer must decide, provide, or relax. If the project keeps its own bug-record convention (its tracker, folder, or docs), that convention governs where records go — resolve it from the project's own surface; a configured records folder is only the carrier for projects that keep none.\n\n" +
		"End with the verdict contract at the top of this prompt: the final line is exactly one bare verdict word — APPROVED if it is acceptable as-is, " +
		"CHANGES_REQUESTED if changes are required, " +
		"or NEEDS_MAINTAINER if the task as stated cannot be completed by editing files in this worktree alone — " +
		"contradictory or impossible requirements, a missing dependency or resource outside the worktree, " +
		"a constraint only a human can lift — never this sandbox's own missing network, module cache, or toolchains: " +
		"a command the jail cannot execute is an environment fact the pipeline's host-side suite gate exists to cover, " +
		"not a maintainer decision and not a halt. NEEDS_MAINTAINER stops the pipeline and waits for the maintainer: " +
		"use it whenever you have good reason to believe the implementing agent can never satisfy what you would " +
		"otherwise request — an endless fix loop is a worse outcome than a halt — but never as an escape from " +
		"ordinary hard work that is merely difficult. A NEEDS_MAINTAINER verdict is valid only when the comments above the " +
		"verdict line name which of those triggers fires, quote the evidence for it, and state exactly what the maintainer " +
		"must decide, provide, or relax. A NEEDS_MAINTAINER carrying no such inventory — its comments are a rules-agreement " +
		"preamble, a restatement of this prompt's own rules, or any other content-free text — is an invalid verdict: " +
		"restate it as CHANGES_REQUESTED with the findings that ground it. Counter-example, observed in production: a review " +
		"whose only comment above the verdict line reads \"Agreement: project rules active...\" parks the run with that " +
		"preamble as the entire reason the maintainer sees — that park answered nothing. Put all review comments above that final line. " +
		"When your harness exposes a `deliver` tool, make that final line the last line of the delivered `content` — " +
		"`summary` names the verdict, `files_changed` stays empty."
	if got != want {
		t.Errorf("Review = %q, want %q", got, want)
	}
	if strings.Contains(got, "Latest test run output") {
		t.Error("Review should omit the test-output section when no logs are given")
	}
	if strings.Contains(got, "tests that restate") {
		t.Error("code review should not carry the test-quality hunt criterion")
	}
}

func TestReviewWithTestLogs(t *testing.T) {
	got, err := Review("the test suite", "A foo_test.go", "--- FAIL: TestBoom", true, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if !strings.Contains(got, "Latest test run output:\n\n--- FAIL: TestBoom") {
		t.Errorf("Review = %q, want the test-output section after the diff", got)
	}
	if !strings.Contains(got, "tests that restate the code instead of exercising their failure modes") {
		t.Error("test review should carry the test-quality hunt criterion")
	}
	if strings.Contains(got, "Tests are out of scope") {
		t.Error("test review must not declare tests out of scope")
	}
	if !strings.Contains(got, "only a bug in the tests under review is in your scope to fix — a finding and grounds for changes") {
		t.Error("test review should carry the test-scoped bug policy")
	}
	if !strings.Contains(got, "Your scope is the test packages and files the change touched") {
		t.Error("test review should scope the reviewer to the changed test packages and files")
	}
	if strings.Contains(got, "do not block approval") {
		t.Error("test review must not carry the dev-review bug policy")
	}
	if !strings.Contains(got, "A fourth verdict exists in this phase only") {
		t.Error("test review should document the REBUILD verdict")
	}
	// The full-suite gate: red output is never approvable, gaming the tests
	// is a finding, and test changes must follow code changes.
	for _, want := range []string{
		"test failures cannot be accepted",
		"a suite that is not green is never APPROVED",
		"removed, skipped, renamed out of run, obfuscated, or tweaked",
		"Test changes follow code changes",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
}

// TestReviewWithAgentReply pins the tester-relay section: only the test
// review carries the test agent's latest reply, and it frames the relay as
// a request the reviewer verifies rather than obeys.
func TestReviewWithAgentReply(t *testing.T) {
	got, err := Review("the test suite", "A foo_test.go", "", true, "the handler fix is outside my test-only scope — please rebuild", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if !strings.Contains(got, "The test agent's latest reply:\n\nthe handler fix is outside my test-only scope — please rebuild") {
		t.Errorf("Review = %q, want the quoted agent reply section", got)
	}
	if !strings.Contains(got, "verdict REBUILD (below)") {
		t.Errorf("Review = %q, want the relay framing that lets the reviewer trigger the rebuild", got)
	}

	phase1, err := Review("the implementation", "M foo.go", "", false, "please rebuild", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if strings.Contains(phase1, "The test agent's latest reply") {
		t.Error("code review must not carry the agent-relay section")
	}
	if strings.Contains(phase1, "A fourth verdict exists in this phase only") {
		t.Error("code review must not offer the REBUILD verdict (the contract paragraph may name it as test-reviews-only)")
	}
}

// TestRebuild pins the tight-context rebuild prompt: the finding is the
// payload, and the prompt fences the agent against rework — approved
// decisions stay untouched and test files stay out of bounds.
func TestRebuild(t *testing.T) {
	got, err := Rebuild("handler drops the error path", "")
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if !strings.Contains(got, "REBUILD — the test phase's review found that the work needs an implementation change:\n\nhandler drops the error path") {
		t.Errorf("Rebuild = %q, want the finding as the payload", got)
	}
	if !strings.Contains(got, "Change only what the finding demands") {
		t.Error("Rebuild should fence against rework of approved decisions")
	}
	if !strings.Contains(got, "never touch the test files") {
		t.Error("Rebuild should keep test files out of the rebuild scope")
	}
}

// TestInvestigateAndFix pins the docs-only flow's prompt pair: the opener
// scopes the run to documentation with a structural enforcement backstop
// and an impossibility escape hatch, and the fix prompt carries the review
// comments under the same docs-only fence.
func TestInvestigateAndFix(t *testing.T) {
	got, err := Investigate("map the worker restart paths", "")
	if err != nil {
		t.Fatalf("Investigate: %v", err)
	}
	for _, want := range []string{
		"map the worker restart paths",
		"Only documentation may be created or changed",
		"the pipeline verifies this structurally and refuses a diff that leaves the docs scope",
		"If the deliverable is not expressible as documentation, say so in your reply",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Investigate = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "test code") {
		t.Errorf("Investigate = %q, the docs scope already bars tests; no test-scoping rule expected", got)
	}

	got, err = InvestigateFix("cite the files backing each claim", "")
	if err != nil {
		t.Fatalf("InvestigateFix: %v", err)
	}
	for _, want := range []string{
		"Documentation review feedback:",
		"cite the files backing each claim",
		"production code and tests stay untouched",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("InvestigateFix = %q, want it to contain %q", got, want)
		}
	}
}

// TestRefactorAndFix pins the behavior-frozen flow's prompt pair: the
// opener freezes behavior and tests and points the suite gate caller-side
// (a no-exec agent round could not run it), and the fix prompt carries
// whichever of the red suite output and review comments failed the round —
// omitted when empty.
func TestRefactorAndFix(t *testing.T) {
	got, err := Refactor("extract the parser", "")
	if err != nil {
		t.Fatalf("Refactor: %v", err)
	}
	for _, want := range []string{
		"extract the parser",
		"the existing test suite is the contract and must stay green, untouched",
		"Do not write, modify, or delete test code or testdata",
		"If you find a bug, record it in your reply instead of fixing it",
		"The suite gate is caller-side, run between rounds on the pipeline's own agent — not in this round",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Refactor = %q, want it to contain %q", got, want)
		}
	}

	const logsHeader = "The frozen test suite failed under the refactoring:"
	const commentsHeader = "Code review feedback on the refactoring:"
	const tail = "Changes stay structure-only — behavior frozen, tests and testdata untouched"
	for _, tt := range []struct {
		name               string
		testLogs, comments string
		want               []string
		notWant            []string
	}{
		{name: "both", testLogs: "--- FAIL: TestParse", comments: "flatten the nesting",
			want: []string{logsHeader, "--- FAIL: TestParse", commentsHeader, "flatten the nesting", tail,
				"find the behavior the refactoring changed and fix the code, never the test"}},
		{name: "logs only", testLogs: "--- FAIL: TestParse",
			want:    []string{logsHeader, "--- FAIL: TestParse", tail},
			notWant: []string{commentsHeader}},
		{name: "comments only", comments: "flatten the nesting",
			want:    []string{commentsHeader, "flatten the nesting", tail},
			notWant: []string{logsHeader}},
		{name: "neither", want: []string{tail}, notWant: []string{logsHeader, commentsHeader}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := RefactorFix(tt.testLogs, tt.comments, "")
			if err != nil {
				t.Fatalf("RefactorFix: %v", err)
			}
			for _, want := range tt.want {
				if !strings.Contains(got, want) {
					t.Errorf("RefactorFix = %q, want it to contain %q", got, want)
				}
			}
			for _, notWant := range tt.notWant {
				if strings.Contains(got, notWant) {
					t.Errorf("RefactorFix = %q, want %q omitted", got, notWant)
				}
			}
		})
	}
}

// TestBugFixAndFix pins the test-first flow's prompt pair: the opener
// makes the repro test part of the deliverable and names the repro-first
// gate, and the fix prompt carries the red output (or the gate's refusal)
// and review comments, omitted when empty.
func TestBugFixAndFix(t *testing.T) {
	got, err := BugFix("login panics on an empty email", "")
	if err != nil {
		t.Fatalf("BugFix: %v", err)
	}
	for _, want := range []string{
		"login panics on an empty email",
		"write the test that reproduces it",
		"The repro test is part of the deliverable",
		"the pipeline runs the diff's tests against the pre-fix code",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("BugFix = %q, want it to contain %q", got, want)
		}
	}

	const logsHeader = "The test suite failed:"
	const commentsHeader = "Code review feedback on the fix:"
	const tail = "a repro test that fails on the pre-fix code, the minimal fix, and a green full suite"
	for _, tt := range []struct {
		name               string
		testLogs, comments string
		want               []string
		notWant            []string
	}{
		{name: "both", testLogs: "--- FAIL: TestLogin", comments: "shrink the diff",
			want: []string{logsHeader, "--- FAIL: TestLogin", commentsHeader, "shrink the diff", tail}},
		{name: "gate refusal only", testLogs: "REPRO-FIRST GATE FAILED: no test files",
			want:    []string{logsHeader, "REPRO-FIRST GATE FAILED: no test files", tail},
			notWant: []string{commentsHeader}},
		{name: "comments only", comments: "shrink the diff",
			want:    []string{commentsHeader, "shrink the diff", tail},
			notWant: []string{logsHeader}},
		{name: "neither", want: []string{tail}, notWant: []string{logsHeader, commentsHeader}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BugFixFix(tt.testLogs, tt.comments, "")
			if err != nil {
				t.Fatalf("BugFixFix: %v", err)
			}
			for _, want := range tt.want {
				if !strings.Contains(got, want) {
					t.Errorf("BugFixFix = %q, want it to contain %q", got, want)
				}
			}
			for _, notWant := range tt.notWant {
				if strings.Contains(got, notWant) {
					t.Errorf("BugFixFix = %q, want %q omitted", got, notWant)
				}
			}
		})
	}
}

// TestReviewRepro pins the bug-fix review framing: the diff's own tests are
// part of the deliverable, the reviewer alone judges whether the repro
// captures the reported bug, both the implementation and its test are in
// scope for findings, and the framing carries no REBUILD verdict and no
// tests-out-of-scope clause.
func TestReviewRepro(t *testing.T) {
	got, err := ReviewRepro("the bug fix and its reproducing test", "M login.go", "--- FAIL: TestLogin", "", "")
	if err != nil {
		t.Fatalf("ReviewRepro: %v", err)
	}
	for _, want := range []string{
		"Review the bug fix and its reproducing test",
		"Latest test run output:\n\n--- FAIL: TestLogin",
		"the diff must carry a test that reproduces the reported bug",
		"you alone judge whether it really does",
		"Here both the implementation and its test are in scope",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("ReviewRepro = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "A fourth verdict exists in this phase only") {
		t.Error("ReviewRepro must not offer the REBUILD verdict (the contract paragraph may name it as test-reviews-only)")
	}
	if strings.Contains(got, "Tests are out of scope") {
		t.Error("ReviewRepro must not declare tests out of scope")
	}
	if strings.Contains(got, "The test agent's latest reply") {
		t.Error("ReviewRepro must not carry the tester-relay section when no reply is given")
	}
	// The diff's own test is the deliverable here, so the run-cumulative
	// scope-attribution clause (a plain review's test-phase disclaimer)
	// stays out: there is no separate test phase to attribute to.
	if strings.Contains(got, "run-cumulative") {
		t.Error("ReviewRepro must not carry the run-cumulative scope-attribution clause")
	}
}

// TestTaskTouchesJail pins the submit-time derivation: a coarse substring
// test on the maintainer-authored task text only — never the diff — so a
// task that names .ai-jail unlocks the carve-out and everything else keeps
// the blanket exclusion.
func TestTaskTouchesJail(t *testing.T) {
	for task, want := range map[string]bool{
		"tighten the .ai-jail grants for the tmp folder": true,
		"add the feature": false,
		"":                false,
	} {
		if got := TaskTouchesJail(task); got != want {
			t.Errorf("TaskTouchesJail(%q) = %v, want %v", task, got, want)
		}
	}
}

// TestImplementJailCarveout pins the opener's jail branch: a task whose own
// text names .ai-jail gets the in-scope wording instead of the blanket
// exclusion — and states the fence the carve-out keeps (only jail changes
// the task asks for are in scope).
func TestImplementJailCarveout(t *testing.T) {
	got, err := Implement("tighten the .ai-jail grants", "")
	if err != nil {
		t.Fatalf("Implement: %v", err)
	}
	for _, want := range []string{
		"This task mentions .ai-jail",
		"make exactly those and no others",
		"if the task asks for no .ai-jail changes, leave .ai-jail untouched",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Implement = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "sandbox or tooling artifacts such as .ai-jail") {
		t.Errorf("Implement = %q, jail task must not carry the blanket exclusion wording", got)
	}
}

// TestImplementFixJailCarveout pins the fix prompt's jail branch: a
// jail-touching task's fix round may act on .ai-jail comments; the zero
// Jail (a non-jail task threaded through the variadic) keeps the blanket
// exclusion.
func TestImplementFixJailCarveout(t *testing.T) {
	got, err := ImplementFix("tighten the jail entry", "", Jail{Touches: true})
	if err != nil {
		t.Fatalf("ImplementFix: %v", err)
	}
	if !strings.Contains(got, "a comment about .ai-jail is yours to act on") {
		t.Errorf("ImplementFix = %q, want the jail carve-out wording", got)
	}
	if strings.Contains(got, "sandbox or tooling artifacts such as .ai-jail") {
		t.Errorf("ImplementFix = %q, jail task must not carry the blanket exclusion wording", got)
	}

	got, err = ImplementFix("rename foo to bar", "", Jail{})
	if err != nil {
		t.Fatalf("ImplementFix (no jail): %v", err)
	}
	if !strings.Contains(got, "sandbox or tooling artifacts such as .ai-jail") {
		t.Errorf("ImplementFix = %q, zero Jail must keep the blanket exclusion wording", got)
	}
}

// TestReviewJailCarveout pins the reviewer's jail branch: a jail-touching
// task switches the scope clause from blanket-ignoring .ai-jail to auditing
// it, with the worktree's spec content relayed as its own labeled section;
// with no spec content relayed the audit mandate still stands but the
// section is omitted. The no-jail default is byte-pinned by TestReview.
func TestReviewJailCarveout(t *testing.T) {
	got, err := Review("the implementation", "M foo.go", "", false, "", "",
		Jail{Touches: true, Spec: "grant read /etc/hosts\n"})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"The worktree's current .ai-jail",
		"relayed here because git ignores it",
		"grant read /etc/hosts",
		"deserve the harshest scrutiny",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "ignore them and never flag them, no matter how wrong they look") {
		t.Errorf("Review = %q, jail task must not carry the blanket exclusion wording", got)
	}

	got, err = Review("the implementation", "M foo.go", "", false, "", "", Jail{Touches: true})
	if err != nil {
		t.Fatalf("Review (no spec): %v", err)
	}
	if !strings.Contains(got, "deserve the harshest scrutiny") {
		t.Errorf("Review = %q, audit mandate must stand without relayed content", got)
	}
	if strings.Contains(got, "relayed here because git ignores it") {
		t.Errorf("Review = %q, relay section must be omitted when no spec content is given", got)
	}
}

// TestSlimReview pins the atomic sub-task review framing: the diff is
// judged against exactly the sub-task's acceptance criteria — later
// sub-tasks' criteria are explicitly not findings — the red suite logs
// relay, and no test-phase framing (and so no REBUILD verdict) exists.
func TestSlimReview(t *testing.T) {
	got, err := SlimReview("subtask 1 (add the adder)", "M adder.go", "--- FAIL: TestAdd", "", "",
		[]string{"Add(2,2) returns 4", "adder.go defines Add"})
	if err != nil {
		t.Fatalf("SlimReview: %v", err)
	}
	for _, want := range []string{
		"Review subtask 1 (add the adder) in this repository",
		"one atomized sub-task of a larger plan",
		"- Add(2,2) returns 4",
		"- adder.go defines Add",
		"A criterion belonging to a later sub-task is not a finding",
		"Latest test run output:\n\n--- FAIL: TestAdd",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SlimReview = %q, want it to contain %q", got, want)
		}
	}
	if strings.Contains(got, "A fourth verdict exists in this phase only") {
		t.Error("SlimReview must not offer the REBUILD verdict (the slim loop runs the suite itself; the contract paragraph may name it as test-reviews-only)")
	}
	// The agentReply param relays the implementing agent's latest reply into
	// the slim framing, the same section the standard Review renders.
	withReply, err := SlimReview("subtask 1 (add the adder)", "M adder.go", "", "the adder overflowed on negatives", "",
		[]string{"Add(2,2) returns 4"})
	if err != nil {
		t.Fatalf("SlimReview: %v", err)
	}
	if !strings.Contains(withReply, "The implementing agent's latest reply:\n\nthe adder overflowed on negatives") {
		t.Errorf("SlimReview = %q, want the implementing agent's reply relayed", withReply)
	}
	// The slim framing carries its own coverage lead: no false promise of a
	// separate test phase that never comes, and the criteria-keyed missing-
	// test rule in its place.
	if strings.Contains(got, "reviewed in a separate phase after this one") {
		t.Error("SlimReview must not promise the standard flow's separate test phase")
	}
	if !strings.Contains(got, "no separate phase in this flow") {
		t.Error("SlimReview should state the slim coverage rule in the standard arm's place")
	}

	// The ordinary framing stays untouched: without criteria, the same
	// shared template carries no sub-task lens.
	plain, err := Review("subtask 1 (add the adder)", "M adder.go", "", false, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if strings.Contains(plain, "atomized sub-task") || strings.Contains(plain, "acceptance criteria:") {
		t.Errorf("Review = %q, want no sub-task framing without acceptance criteria", plain)
	}
	// The acceptance-criteria framing swaps the run-cumulative scope
	// clause for its own escape clause: scope findings key on the
	// sub-task's criteria, never the blanket authorship attribution.
	if !strings.Contains(got, "The acceptance criteria's escape") {
		t.Errorf("SlimReview = %q, want the acceptance criteria's escape clause", got)
	}
	if strings.Contains(got, "run-cumulative") {
		t.Error("SlimReview must not carry the run-cumulative scope-attribution clause")
	}
}

// TestReviewEmptyDiff pins the blind-collection guard: a review handed no
// diff must not go hunting the worktree — the prompt forbids reconstructing
// the change, routes NEEDS_MAINTAINER when the prompt's inputs describe
// work the collection failed to carry and CHANGES_REQUESTED when nothing
// describes any, and a non-empty diff renders none of it.
func TestReviewEmptyDiff(t *testing.T) {
	got, err := Review("the implementation", "", "", false, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"has NO DIFF",
		"Do not search the worktree",
		"the collection failed and the verdict is NEEDS_MAINTAINER, naming the empty diff",
		"delivered nothing and the verdict is CHANGES_REQUESTED, saying exactly that",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	full, err := Review("the implementation", "M foo.go", "", false, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if strings.Contains(full, "NO DIFF") {
		t.Errorf("Review = %q, a non-empty diff must not carry the empty-diff contract", full)
	}
}

// TestReviewClaimDiff pins the hand-off confirmation framing: a claim
// review's empty diff is by design, so the prompt carries the
// claim-verification contract — repository inspection in scope, the claim
// approved or rejected, NEEDS_MAINTAINER never for the emptiness — and the
// blind-collection guard stays out of it. Neither framing leaks into the
// other, and the scope clause speaks of the claim, not a diff above that
// does not exist.
func TestReviewClaimDiff(t *testing.T) {
	got, err := Review("the implementing session's test-only hand-off claim", "", "", false, "", "", Claim{})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"NO DIFF — by design, not by failure",
		"Verifying the claim against the repository is this review's job",
		"a confirmed hand-off — verdict APPROVED",
		"a rejected claim — verdict CHANGES_REQUESTED, naming exactly that change",
		"NEEDS_MAINTAINER stays reserved for a task that cannot be completed as stated at all",
		"the claim in the focus above",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	for _, ban := range []string{
		"Do not search the worktree",
		"the collection failed and the verdict is NEEDS_MAINTAINER, naming the empty diff",
		"Your scope is the diff above",
	} {
		if strings.Contains(got, ban) {
			t.Errorf("Review = %q, the claim framing must not carry %q", got, ban)
		}
	}
	// Without the claim flag the plain empty-diff review keeps its guard —
	// a genuine empty collection is still a failed collection.
	plain, err := Review("the implementation", "", "", false, "", "")
	if err != nil {
		t.Fatalf("Review (plain): %v", err)
	}
	if !strings.Contains(plain, "Do not search the worktree") || strings.Contains(plain, "by design, not by failure") {
		t.Errorf("Review (plain) = %q, want the blind-collection guard and no claim framing", plain)
	}
}

// TestReviewPlanDiff pins the plan-review framing: a plan review's empty
// diff is the phase order's design, so the prompt carries the
// plan-verification contract — repository inspection in scope, the phase
// rule (judge the plan, write no code), the plan-shaped verdict contract,
// NEEDS_MAINTAINER never for the emptiness — and the blind-collection guard
// stays out of it. Neither framing leaks into the other, and the scope
// clause speaks of the plan, not a diff above that does not exist.
func TestReviewPlanDiff(t *testing.T) {
	got, err := Review("the plan for this run. The task:\n\nship the widget\n\nThe plan:\n\nSub-task 1: build the widget.", "", "", false, "", "", Plan{})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"NO DIFF — by design, not by failure",
		"Verifying the plan against the repository is this review's job",
		"this is the plan-review phase, so you write no code, change no files, and judge the plan only",
		"APPROVED when the plan is sound for the task",
		"CHANGES_REQUESTED names the plan's defects precisely",
		"NEEDS_MAINTAINER stays reserved for a task that cannot be completed as stated at all",
		"the plan in the focus above",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	for _, ban := range []string{
		"Do not search the worktree",
		"the collection failed and the verdict is NEEDS_MAINTAINER, naming the empty diff",
		"Your scope is the diff above",
		// The claim framing is its own branch: a plan review must never
		// inherit the hand-off confirmation's contract.
		"Verifying the claim against the repository is this review's job",
	} {
		if strings.Contains(got, ban) {
			t.Errorf("Review = %q, the plan framing must not carry %q", got, ban)
		}
	}
}

// TestIsTestOnlyHandoff pins the hand-off marker's parse: the bare final
// line is the hand-off, and so are its markdown-emphasized forms — a dev
// that emits the bolded marker means the hand-off, and a parse that misses
// it strands the run in the empty-diff review. A marker buried mid-reply
// or a near-miss final line is not a hand-off. Lockstep with the prompt
// contract: implement.md's hand-off clause names the exact marker this
// parse accepts, so a template rewording that drops it fails here.
func TestIsTestOnlyHandoff(t *testing.T) {
	impl, err := Implement("write tests only", "", true)
	if err != nil {
		t.Fatalf("Implement: %v", err)
	}
	if !strings.Contains(impl, "exactly "+TestOnlyHandoff) {
		t.Errorf("implement prompt = %q, want the hand-off clause naming the exact marker %q", impl, TestOnlyHandoff)
	}
	for _, c := range []struct {
		reply string
		want  bool
	}{
		{"investigated the task; no implementation change is needed\n" + TestOnlyHandoff, true},
		{"investigated the task\n**" + TestOnlyHandoff + "**", true},
		{"investigated the task\n*" + TestOnlyHandoff + "*", true},
		{"investigated the task\n  " + TestOnlyHandoff + "  ", true},
		{"\n\n" + TestOnlyHandoff + "\n", true},
		{TestOnlyHandoff + " would end this\nbut more work happened", false},
		{"investigated the task\nTEST ONLY HANDOFF", false},
		{"investigated the task\n**" + TestOnlyHandoff + "** — thanks", false},
		// Emptiness is decided on the raw line: a trailing *** divider is
		// non-empty text, so a marker above it is not the reply's end —
		// stripping before the check would let the divider pass for
		// nothing and parse the marker as the hand-off.
		{"investigated the task\n" + TestOnlyHandoff + "\n***", false},
		{"investigated the task\n***", false},
		{"", false},
	} {
		if got := IsTestOnlyHandoff(c.reply); got != c.want {
			t.Errorf("IsTestOnlyHandoff(%q) = %v, want %v", c.reply, got, c.want)
		}
	}
}

// TestTriage pins the entry-classification prompt's render: the failing
// suite output, the change's brief (the focus) and the producing agent's
// reply ride in, the classification vocabulary (NOT ALLOWED / ALLOWED TO
// FAIL) and the three-verdict contract render, and APPROVED is named only
// to be refused — nothing approves a red suite. The optional sections drop
// out with their inputs: no baseline face, no reply, no logs, no section;
// the diff embeds inline, swaps for the oversized-diff file handoff, or
// becomes the NO-DIFF clause when the run has edited nothing. The bug
// policy arms only on a configured dir (read-only-scoped: records are the
// one write, named above the verdict line); an empty dir renders none.
func TestTriage(t *testing.T) {
	got, err := Triage("ship the widget", "the dev session's reply", "green",
		"--- FAIL: TestBoom\nboom", "M adder.go\n+the line", "", nil)
	if err != nil {
		t.Fatalf("Triage: %v", err)
	}
	for _, want := range []string{
		"You are the test phase's entry classifier",
		"The change's brief:\n\nship the widget",
		"The producing agent's latest reply",
		"the dev session's reply",
		"Baseline suite face",
		"preflight gate: green.",
		"The failing suite's output:\n\n--- FAIL: TestBoom\nboom",
		"The full diff of the change:\n\nM adder.go\n+the line",
		"NOT ALLOWED",
		"ALLOWED TO FAIL",
		"REBUILD, CHANGES_REQUESTED, or NEEDS_MAINTAINER",
		"APPROVED does not exist in this phase",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Triage = %q, want it to contain %q", got, want)
		}
	}
	for _, notWant := range []string{
		"Bug policy", // unarmed (no filing folder), the classifier renders no bug policy
		"The change carries NO DIFF",
	} {
		if strings.Contains(got, notWant) {
			t.Errorf("Triage = %q, want %q absent", got, notWant)
		}
	}

	// The optional sections drop out with their inputs: an unavailable
	// baseline face (never run, skipped, or timed out), a handoff-less
	// brief, and a verdict-less suite output each leave their section out.
	bare, err := Triage("ship the widget", "", "", "", "M adder.go", "", nil)
	if err != nil {
		t.Fatalf("Triage (bare): %v", err)
	}
	for _, notWant := range []string{
		"Baseline suite face",
		"The producing agent's latest reply",
		"The failing suite's output",
	} {
		if strings.Contains(bare, notWant) {
			t.Errorf("Triage (bare) = %q, want %q absent with its input empty", bare, notWant)
		}
	}

	// The oversized-diff handoff swaps the inline diff for the file
	// handoff, byte-faithful to the review framing's shape.
	handoff, err := Triage("ship the widget", "", "red", "--- FAIL: TestBoom", "", "", &DiffHandoff{
		Path:  ".daedalus-review/diff.patch",
		Lines: 7,
		Stat:  "M a.go | 2 +-\n",
		Files: []string{"lines 1-4: a.go", "lines 5-7: b.go"},
	})
	if err != nil {
		t.Fatalf("Triage (handoff): %v", err)
	}
	for _, want := range []string{
		"is written to `.daedalus-review/diff.patch` in this worktree (7 lines)",
		"Change digest (git diff --compact-summary):\n\nM a.go | 2 +-",
		"- lines 1-4: a.go\n- lines 5-7: b.go\n",
		"Baseline suite face",
		"preflight gate: red.",
	} {
		if !strings.Contains(handoff, want) {
			t.Errorf("Triage (handoff) = %q, want it to contain %q", handoff, want)
		}
	}
	for _, notWant := range []string{
		"The full diff of the change",
		"The change carries NO DIFF",
	} {
		if strings.Contains(handoff, notWant) {
			t.Errorf("Triage (handoff) = %q, want %q absent from the handoff framing", handoff, notWant)
		}
	}

	// A run that has edited nothing classifies from the suite output, the
	// brief, and the baseline face alone — the NO-DIFF clause says so.
	noDiff, err := Triage("ship the widget", "", "", "--- FAIL: TestBoom", "", "", nil)
	if err != nil {
		t.Fatalf("Triage (no diff): %v", err)
	}
	for _, want := range []string{
		"The change carries NO DIFF",
		"classify each such failure by what its fix demands",
	} {
		if !strings.Contains(noDiff, want) {
			t.Errorf("Triage (no diff) = %q, want it to contain %q", noDiff, want)
		}
	}
}

// TestReviewTestScopeAndGateWording pins the two test-review clauses that
// key on the diff handoff and the relayed logs: with a diff file handoff
// the scope clause names the digest and the file — never "the diff above" —
// and with no relayed output the gate clause speaks of the run, not an
// output above that does not exist.
func TestReviewTestScopeAndGateWording(t *testing.T) {
	handoff := &DiffHandoff{
		Path:  ".daedalus-review/diff.patch",
		Lines: 3,
		Stat:  "M x_test.go | 2 +-\n",
		Files: []string{"lines 1-3: x_test.go"},
	}
	got, err := Review("the test suite", "", "", true, "", "", handoff)
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if !strings.Contains(got, "the digest and diff file above name them") {
		t.Errorf("Review = %q, want the handoff-aware scope clause", got)
	}
	if strings.Contains(got, "the diff above shows them") {
		t.Errorf("Review = %q, handoff framing must not claim the diff is above", got)
	}

	noLogs, err := Review("the test suite", "A foo_test.go", "", true, "", "")
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if !strings.Contains(noLogs, "The full-suite run is the gate") {
		t.Errorf("Review = %q, want the run wording when no logs relay", noLogs)
	}
	if strings.Contains(noLogs, "full-suite output above") {
		t.Errorf("Review = %q, gate clause must not point at an absent output", noLogs)
	}
	// The task-ruling escape: a task that rules out test changes for its
	// work makes a missing covering test a noted ruling, not a finding —
	// and the inter-phase reversion warning tells the reviewer to weigh
	// test files as they stand now, not as the tester's reply claims them.
	if !strings.Contains(noLogs, "When the task text in the focus explicitly rules out test changes for this work, a missing covering test is not a finding either") {
		t.Errorf("Review = %q, want the task-ruling escape in the test-review scope clause", noLogs)
	}
	if !strings.Contains(noLogs, "The implementation cycle between your looks may also have edited or reverted test files") {
		t.Errorf("Review = %q, want the inter-phase reversion warning", noLogs)
	}
}

// TestSlimPrompts pins the slim flow's prompt set: the planner opener is
// pure generation — the task and a prose plan, with the JSON contract gone
// from it — the parse round carries the planner's plan plus the raw
// SlimSubtask JSON array contract, the parse re-ask relays only the parse
// failure (never the plan — the workflow composes the parse prompt above
// it), the step prompt frames the sub-task inside the run's progress (index
// of total) — with the approved plan rendered as context-only framing when
// carried (the first slim-step, whose round opens the coding model's
// conversation) and the inherited-conversation clause when not — and the
// fix prompt relays only the failure inputs it was
// given.
func TestSlimPrompts(t *testing.T) {
	plan, err := SlimPlan("ship the widget", "")
	if err != nil {
		t.Fatalf("SlimPlan: %v", err)
	}
	for _, want := range []string{"ship the widget", "Do not call any tool to hand off or deliver the plan", "Do not emit JSON, arrays, or code fences"} {
		if !strings.Contains(plan, want) {
			t.Errorf("SlimPlan = %q, want it to contain %q", plan, want)
		}
	}
	for _, notWant := range []string{`"acceptance_criteria"`, "raw JSON array"} {
		if strings.Contains(plan, notWant) {
			t.Errorf("SlimPlan = %q, the JSON contract moved to the parse round; want %q absent", plan, notWant)
		}
	}

	parse, err := SlimParse("add the adder, then multiply")
	if err != nil {
		t.Fatalf("SlimParse: %v", err)
	}
	for _, want := range []string{
		"add the adder, then multiply", "raw JSON array", `"acceptance_criteria"`,
		"No prose, no markdown code fences",
	} {
		if !strings.Contains(parse, want) {
			t.Errorf("SlimParse = %q, want it to contain %q", parse, want)
		}
	}

	reask, err := SlimParseReask("the JSON array is empty")
	if err != nil {
		t.Fatalf("SlimParseReask: %v", err)
	}
	for _, want := range []string{
		"could not be parsed as the required JSON array", "the JSON array is empty",
		"ONLY the raw JSON array",
	} {
		if !strings.Contains(reask, want) {
			t.Errorf("SlimParseReask = %q, want it to contain %q", reask, want)
		}
	}
	if strings.Contains(reask, "add the adder, then multiply") {
		t.Errorf("SlimParseReask = %q, want the plan absent (the parse prompt rides above the re-ask)", reask)
	}

	step, err := SlimStep(2, 3, SlimSubtask{
		ID: 2, Type: "fix", TargetFiles: []string{"a.go"},
		Description: "patch it", AcceptanceCriteria: []string{"tests pass", "lint clean"},
	}, "")
	if err != nil {
		t.Fatalf("SlimStep: %v", err)
	}
	for _, want := range []string{"sub-tasks 2 of 3", "patch it", `"a.go"`, "tests pass", "lint clean"} {
		if !strings.Contains(step, want) {
			t.Errorf("SlimStep = %q, want it to contain %q", step, want)
		}
	}
	if !strings.Contains(step, "Plan and earlier sub-tasks are in this conversation") {
		t.Errorf("SlimStep without a plan = %q, want the inherited-conversation clause (later rounds chain the first step's conversation)", step)
	}

	// The first sub-task's prompt carries the approved plan as context —
	// the planner stage runs its own conversation now, so the plan
	// reaches the coding model only as prompt text on the round that
	// opens its conversation.
	firstStep, err := SlimStep(1, 3, SlimSubtask{
		ID: 1, Type: "implement", TargetFiles: []string{"adder.go"},
		Description: "add it", AcceptanceCriteria: []string{"works"},
	}, "", "Sub-task 1 (implement, adder.go): add the adder.")
	if err != nil {
		t.Fatalf("SlimStep with plan: %v", err)
	}
	for _, want := range []string{
		"The approved plan, for context only",
		"Sub-task 1 (implement, adder.go): add the adder.",
		"sub-tasks 1 of 3", "add it",
	} {
		if !strings.Contains(firstStep, want) {
			t.Errorf("SlimStep with plan = %q, want it to contain %q", firstStep, want)
		}
	}
	if strings.Contains(firstStep, "Plan and earlier sub-tasks are in this conversation") {
		t.Errorf("SlimStep with plan = %q, want the inherited-conversation clause replaced by the plan context", firstStep)
	}

	fix, err := SlimFix("patch it", "FAIL logs", "shape wrong", "")
	if err != nil {
		t.Fatalf("SlimFix: %v", err)
	}
	for _, want := range []string{"patch it", "Failing suite output", "FAIL logs", "Reviewer comments", "shape wrong"} {
		if !strings.Contains(fix, want) {
			t.Errorf("SlimFix = %q, want it to contain %q", fix, want)
		}
	}
	commentsOnly, err := SlimFix("patch it", "", "shape wrong", "")
	if err != nil {
		t.Fatalf("SlimFix: %v", err)
	}
	if strings.Contains(commentsOnly, "Failing suite output") {
		t.Errorf("SlimFix = %q, want the suite section omitted with no logs", commentsOnly)
	}
	if !strings.Contains(commentsOnly, "shape wrong") {
		t.Errorf("SlimFix = %q, want the reviewer comments relayed", commentsOnly)
	}
}

// TestReviewWithDiffHandoff pins the oversized-diff framing: the file
// handoff replaces the embedded diff — the path, line count, digest, and
// per-file table of contents render, and the raw diff body is absent — and
// both clauses that name the diff switch to the file ("the diff file" in
// the jail relay, "the change under review — the diff file above" in the
// scope clause). The jail carve-out rides along in the same variadic.
func TestReviewWithDiffHandoff(t *testing.T) {
	handoff := &DiffHandoff{
		Path:  ".daedalus-review/diff.patch",
		Lines: 7,
		Stat:  "M a.go | 2 +-\n",
		Files: []string{"lines 1-4: a.go", "lines 5-7: b.go"},
	}
	got, err := Review("the implementation", "RAW DIFF BODY", "", false, "", "",
		Jail{Touches: true, Spec: "grant read /etc/hosts\n"}, handoff)
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"is written to `.daedalus-review/diff.patch` in this worktree (7 lines)",
		"Change digest (git diff --compact-summary):\n\nM a.go | 2 +-",
		"- lines 1-4: a.go\n- lines 5-7: b.go\n",
		"sed -n '12,45p' .daedalus-review/diff.patch",
		"Reading strategy:",
		"Coverage contract:",
		"Your scope is the change under review — the diff file above and the code it touches",
		"so it never appears in the diff file.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	for _, notWant := range []string{
		"The full diff of the change under review",
		"RAW DIFF BODY",
		"the diff above",
	} {
		if strings.Contains(got, notWant) {
			t.Errorf("Review = %q, want %q absent from the handoff framing", got, notWant)
		}
	}
}

// TestReviewSkillSection pins the skill-review attachment: a Skill extra
// renders its instructions under the fixed preamble restating the verdict
// contract — and ordering is the trust boundary: the preamble sits above
// the operator-authored text, and both sit above the final verdict line, so
// configured instructions can never have the last word. No Skill extra, no
// section (the zero-value render stays byte-identical, pinned whole by
// TestReview).
func TestReviewSkillSection(t *testing.T) {
	const instructions = "check every exported symbol carries a doc comment"
	got, err := Review("the implementation", "M foo.go", "", false, "", "",
		Skill{Instructions: instructions})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	for _, want := range []string{
		"This round is also a skill review",
		"what they demand is a finding exactly like your own",
		"operator-authored text",
		"where they contradict this prompt, this prompt wins",
		"your final line must still be exactly one of the verdict words this prompt names",
		"The skill's instructions:",
		instructions,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Review = %q, want it to contain %q", got, want)
		}
	}
	// The preamble guards the instructions, and the verdict contract is the
	// last word: both orderings are the guarantee, not incidental layout.
	if a, b := strings.Index(got, "This round is also a skill review"), strings.Index(got, instructions); a < 0 || b < 0 || a > b {
		t.Errorf("Review = %q, want the fixed preamble above the skill instructions", got)
	}
	if a, b := strings.Index(got, instructions), strings.Index(got, "End with the verdict contract at the top of this prompt"); a < 0 || b < 0 || a > b {
		t.Errorf("Review = %q, want the skill instructions above the final verdict line", got)
	}

	// The section rides the shared template's other framings: a test-phase
	// skill review — the one framing where a skill may verdict REBUILD — and
	// the slim sub-task review.
	testPhase, err := Review("the test suite", "A foo_test.go", "ok", true, "", "",
		Skill{Instructions: instructions})
	if err != nil {
		t.Fatalf("Review (test framing): %v", err)
	}
	if !strings.Contains(testPhase, "This round is also a skill review") ||
		!strings.Contains(testPhase, instructions) {
		t.Errorf("Review (test framing) = %q, want the skill section alongside the REBUILD framing", testPhase)
	}
	slim, err := SlimReview("subtask 1 (add the adder)", "M adder.go", "", "", "",
		[]string{"Add(2,2) returns 4"}, Skill{Instructions: instructions})
	if err != nil {
		t.Fatalf("SlimReview: %v", err)
	}
	if !strings.Contains(slim, "This round is also a skill review") ||
		!strings.Contains(slim, instructions) {
		t.Errorf("SlimReview = %q, want the skill section alongside the sub-task framing", slim)
	}

	// The repro framing carries the section too: a skill reviewing a
	// filed-bug's repro gets the same preamble guard.
	repro, err := ReviewRepro("the repro for the reported bug", "A repro_test.go", "", "", "",
		Skill{Instructions: instructions})
	if err != nil {
		t.Fatalf("ReviewRepro: %v", err)
	}
	if !strings.Contains(repro, "This round is also a skill review") ||
		!strings.Contains(repro, instructions) {
		t.Errorf("ReviewRepro = %q, want the skill section alongside the repro framing", repro)
	}

	// Two Skill extras: the last wins, like every attachment kind.
	both, err := Review("the implementation", "M foo.go", "", false, "", "",
		Skill{Instructions: "first instructions"}, Skill{Instructions: "second instructions"})
	if err != nil {
		t.Fatalf("Review (two skills): %v", err)
	}
	if !strings.Contains(both, "second instructions") || strings.Contains(both, "first instructions") {
		t.Errorf("Review = %q, want only the last Skill extra's instructions", both)
	}

	// No Skill extra, no section — even alongside the other attachments.
	plain, err := Review("the implementation", "M foo.go", "", false, "", "", Jail{})
	if err != nil {
		t.Fatalf("Review (no skill): %v", err)
	}
	if strings.Contains(plain, "This round is also a skill review") ||
		strings.Contains(plain, instructions) {
		t.Errorf("Review = %q, want no skill section without a Skill extra", plain)
	}
}

// TestSlimReviewWithDiffHandoff pins the handoff inside the slim sub-task
// framing: the file handoff and the sub-task's acceptance criteria (and the
// red suite relay) render together in the one shared template.
func TestSlimReviewWithDiffHandoff(t *testing.T) {
	handoff := &DiffHandoff{
		Path:  ".daedalus-review/diff.patch",
		Lines: 7,
		Stat:  "M a.go | 2 +-\n",
		Files: []string{"lines 1-4: a.go", "lines 5-7: b.go"},
	}
	got, err := SlimReview("subtask 1 (add the adder)", "RAW DIFF BODY", "--- FAIL: TestAdd", "", "",
		[]string{"Add(2,2) returns 4"}, handoff)
	if err != nil {
		t.Fatalf("SlimReview: %v", err)
	}
	for _, want := range []string{
		"is written to `.daedalus-review/diff.patch` in this worktree (7 lines)",
		"- lines 1-4: a.go\n- lines 5-7: b.go\n",
		"these acceptance criteria:\n\n- Add(2,2) returns 4",
		"Latest test run output:\n\n--- FAIL: TestAdd",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SlimReview = %q, want it to contain %q", got, want)
		}
	}
	for _, notWant := range []string{"The full diff of the change under review", "RAW DIFF BODY"} {
		if strings.Contains(got, notWant) {
			t.Errorf("SlimReview = %q, want %q absent from the handoff framing", got, notWant)
		}
	}
}
