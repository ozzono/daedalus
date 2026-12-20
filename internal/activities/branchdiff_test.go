package activities

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ozzono/daedalus/internal/config"
)

// fixtureGit runs one git command against dir, failing the test loudly —
// the fixtures below build real branch/worktree shapes, and a fixture step
// that silently failed would invalidate every assertion downstream of it.
func fixtureGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

// fixtureBaseBranch resolves a fixture repo's checked-out branch — never a
// hard-coded name: ambient git may default the initial branch to master or
// main, and the fixtures must build on whatever the repository actually
// carries.
func fixtureBaseBranch(t *testing.T, repo string) string {
	t.Helper()
	out, err := runGit(context.Background(), "-C", repo, "symbolic-ref", "--short", "HEAD")
	if err != nil || strings.TrimSpace(out) == "" {
		t.Fatalf("resolve the fixture repo's base branch: %v (%q)", err, out)
	}
	return strings.TrimSpace(out)
}

// committedBranchFixture builds the continued-run shape the branch-diff
// fallback serves: a base repository with one commit, a branch holding the
// deliverable as commits the base branch does not carry (the preserved
// aborted-work snapshot a continued run resumes), and a worktree on that
// branch with a clean tree — the collector must reach the commits without
// any working-tree edit. The returned anchor is the deliverable base — the
// merge-base of the branch against the repo's base branch, the value
// CreateWorktreeActivity records as BaseDeliverableAnchor.
func committedBranchFixture(t *testing.T, deliverable string) (worktree, repo, anchor string) {
	t.Helper()
	repo = gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	base := fixtureBaseBranch(t, repo)
	fixtureGit(t, repo, "checkout", "-q", "-b", "deliverable-branch")
	// The deliverable lives wholly in commits — the exact shape a
	// continuation inherits from the preserved aborted-work snapshot.
	if err := os.WriteFile(filepath.Join(repo, "feature.go"), []byte(deliverable), 0o644); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, repo, "add", "-A")
	fixtureGit(t, repo, "-c", "user.name=daedalus", "-c", "user.email=daedalus@local", "commit", "-q", "-m", "the deliverable, committed")
	// The main checkout must leave the branch before the linked worktree
	// can check it out (git refuses a second checkout of a held branch).
	fixtureGit(t, repo, "checkout", "-q", base)
	// A linked worktree on the deliverable branch, clean tree, HEAD at the
	// branch tip — the no-edit review round's worktree.
	worktree = t.TempDir()
	fixtureGit(t, repo, "worktree", "add", "-q", worktree, "deliverable-branch")
	out, err := runGit(context.Background(), "-C", repo, "merge-base", "deliverable-branch", base)
	if err != nil {
		t.Fatalf("merge-base: %v", err)
	}
	return worktree, repo, strings.TrimSpace(out)
}

// emptyAnchoredWorktree builds the nothing-anywhere shape the sentinel
// serves: a worktree whose branch tip IS its recorded deliverable base (no
// commits past it) and whose tree is clean — the worktree diff against
// HEAD and the whole-branch diff against the anchor are both empty. This
// is also exactly the anchor the recorded anchor's own value equals.
func emptyAnchoredWorktree(t *testing.T) (worktree, anchor string) {
	t.Helper()
	repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	base := fixtureBaseBranch(t, repo)
	worktree = t.TempDir()
	fixtureGit(t, repo, "worktree", "add", "-q", worktree, "-b", "anchored-branch")
	out, err := runGit(context.Background(), "-C", repo, "merge-base", "anchored-branch", base)
	if err != nil {
		t.Fatalf("merge-base: %v", err)
	}
	return worktree, strings.TrimSpace(out)
}

// commitBranchWorktree adds one more commit on a fixture's worktree branch —
// the agent-committed-despite-the-ban shape HEAD past the anchor covers.
func commitBranchWorktree(t *testing.T, worktree, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(worktree, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, worktree, "add", name)
	fixtureGit(t, worktree, "-c", "user.name=daedalus", "-c", "user.email=daedalus@local", "commit", "-q", "-m", "later commit")
}

// TestCollectReviewDiffFallsBackToBranchDiff pins the fallback's core
// contract (R1): a no-edit round on a branch whose deliverable lives
// wholly in commits — empty `git diff HEAD`, HEAD exactly at the recorded
// anchor — presents the whole-branch diff `anchor...HEAD` to the
// reviewer's collection, prepended with the provenance label, instead of
// reporting an empty diff. With the fallback, the deliverable a
// continuation inherited from the preserved aborted-work snapshot reaches
// the review prompt; without it, the collection renders empty and the run
// parks over work it cannot see. The worktree diff takes precedence when
// it is non-empty: an ordinary round is the pre-fallback collection, no
// provenance label.
func TestCollectReviewDiffFallsBackToBranchDiff(t *testing.T) {
	ctx := context.Background()
	deliverable := "package feature\n\nfunc Feature() {}\n"

	t.Run("empty worktree diff on committed work presents the branch diff", func(t *testing.T) {
		wt, _, anchor := committedBranchFixture(t, deliverable)
		diff, handoff, err := collectReviewDiff(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("collectReviewDiff: %v", err)
		}
		if handoff != nil {
			t.Fatalf("a small branch diff produced a handoff: %+v", handoff)
		}
		if !strings.Contains(diff, "new file mode") || !strings.Contains(diff, "func Feature()") {
			t.Errorf("collected diff = %q, want the branch's committed deliverable", diff)
		}
		if !strings.Contains(diff, branchDiffProvenance(anchor)) {
			t.Errorf("collected diff = %q, want the provenance label for the %s..HEAD range prepended", diff, anchor)
		}
		// The collection restores the index it staged over: a parked run's
		// preserved worktree must never carry the collector's own
		// intent-to-add entries.
		remaining, err := runGit(ctx, "-C", wt, "diff")
		if err != nil {
			t.Fatalf("git diff after collection: %v", err)
		}
		if remaining != "" {
			t.Errorf("post-collection `git diff` = %q, want empty — the intent-to-add entries must be reset", remaining)
		}
	})

	t.Run("a non-empty worktree diff is the ordinary collection", func(t *testing.T) {
		wt, _, anchor := committedBranchFixture(t, deliverable)
		if err := os.WriteFile(filepath.Join(wt, "round.go"), []byte("package round\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		diff, handoff, err := collectReviewDiff(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("collectReviewDiff: %v", err)
		}
		if handoff != nil {
			t.Fatalf("a small diff produced a handoff: %+v", handoff)
		}
		if !strings.Contains(diff, "package round") {
			t.Errorf("collected diff = %q, want the round's own worktree edit", diff)
		}
		if strings.Contains(diff, branchDiffProvenance(anchor)) || strings.Contains(diff, "func Feature()") {
			t.Errorf("collected diff = %q, want no fallback content — the worktree diff answered first", diff)
		}
	})

	t.Run("an unrecorded anchor keeps the pre-fallback collection", func(t *testing.T) {
		wt, _, _ := committedBranchFixture(t, deliverable)
		diff, handoff, err := collectReviewDiff(ctx, wt, "")
		if err != nil {
			t.Fatalf("collectReviewDiff: %v", err)
		}
		if diff != "" || handoff != nil {
			t.Errorf("collection = (%q, %v), want the byte-for-byte empty pre-fallback result", diff, handoff)
		}
	})
}

// TestCollectReviewDiffPresentsAgentCommits pins the converted halt arm:
// HEAD moved past the anchor with an empty worktree diff — the
// agent-committed-despite-the-ban shape the NEEDS_MAINTAINER halt used to
// stop the run over — is the same deliverable-in-commits state, presented
// as the branch diff instead of halted (R1).
func TestCollectReviewDiffPresentsAgentCommits(t *testing.T) {
	ctx := context.Background()
	wt, _, anchor := committedBranchFixture(t, "package feature\n")
	commitBranchWorktree(t, wt, "extra.go", "package extra\n")
	diff, _, err := collectReviewDiff(ctx, wt, anchor)
	if err != nil {
		t.Fatalf("collectReviewDiff: %v", err)
	}
	if !strings.Contains(diff, "package extra") {
		t.Errorf("collected diff = %q, want the post-anchor commit presented", diff)
	}
	if !strings.Contains(diff, branchDiffProvenance(anchor)) {
		t.Errorf("collected diff = %q, want the provenance label", diff)
	}
}

// TestCollectReviewDiffUncollectableErrors pins the residual error path
// at the collection layer: an anchored branch whose tip IS the anchor and
// a clean worktree — nothing in commits, nothing in the tree — fails the
// collection with the sentinel, and the sentinel path restores the index
// before returning (the worktree outlives this round: a park preserves
// it). The end-to-end routing — sentinel out of the activity, no reviewer
// round, the message's branch/anchor/steps story — lives beside the
// detector's trio in agentsession_test.go.
func TestCollectReviewDiffUncollectableErrors(t *testing.T) {
	ctx := context.Background()
	wt, anchor := emptyAnchoredWorktree(t)

	_, _, err := collectReviewDiff(ctx, wt, anchor)
	if err == nil {
		t.Fatal("collection = nil error, want ErrUncollectableDiff over the empty-everywhere state")
	}
	if !strings.Contains(err.Error(), ErrUncollectableDiff.Error()) {
		t.Errorf("error = %v, want it to carry the ErrUncollectableDiff marker", err)
	}
	// The unchanged-base shape — the branch tip IS the base's tip — is the
	// loop park's primary face: the base carries the branch tip trivially,
	// so the message must name the satisfaction and read as resolved-by-hand
	// rather than transient (the full wording's pin is
	// TestUncollectableDiffNamesBaseSatisfaction below).
	if !strings.Contains(err.Error(), "already satisfied by the base") {
		t.Errorf("error = %v, want the base-satisfied wording on the unchanged-base loop shape", err)
	}
	// The sentinel path restores the index before returning — the
	// worktree outlives this round (a park preserves it).
	remaining, err := runGit(ctx, "-C", wt, "diff")
	if err != nil {
		t.Fatalf("git diff after the error: %v", err)
	}
	if remaining != "" {
		t.Errorf("post-error `git diff` = %q, want empty — the collector's staging must be restored", remaining)
	}
}

// handMergedWorktree builds the base-satisfied shape the restart-futility
// wording serves: the maintainer took the deliverable branch into the
// repository's base branch by hand — a no-ff merge commit, so the base tip
// carries the branch tip while standing apart from it — and the continued
// run's worktree stands on the branch at its old tip, tree clean. The
// recorded deliverable anchor degenerates to the branch tip (the
// merge-base of a branch its base already carries), so the whole-branch
// diff is empty and the collection reaches the sentinel: the exact
// hand-merged-then-continued park the satisfied message names. Returns the
// worktree, the repository, and the recorded anchor.
func handMergedWorktree(t *testing.T, deliverable string) (worktree, repo, anchor string) {
	t.Helper()
	repo = gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
	base := fixtureBaseBranch(t, repo)
	fixtureGit(t, repo, "checkout", "-q", "-b", "deliverable-branch")
	// The deliverable lives wholly in commits, the tree stays clean — the
	// no-edit round's worktree on the preserved aborted-work snapshot.
	if err := os.WriteFile(filepath.Join(repo, "feature.go"), []byte(deliverable), 0o644); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, repo, "add", "-A")
	fixtureGit(t, repo, "-c", "user.name=daedalus", "-c", "user.email=daedalus@local", "commit", "-q", "-m", "the deliverable, committed")
	fixtureGit(t, repo, "checkout", "-q", base)
	// The hand merge: a merge commit on the base branch — no fast-forward,
	// so the base tip and the branch tip stay distinct commits and the
	// satisfied message's two shas name genuinely different values.
	fixtureGit(t, repo, "-c", "user.name=daedalus", "-c", "user.email=daedalus@local", "merge", "--no-ff", "-q", "-m", "hand-merge the deliverable", "deliverable-branch")
	worktree = t.TempDir()
	fixtureGit(t, repo, "worktree", "add", "-q", worktree, "deliverable-branch")
	out, err := runGit(context.Background(), "-C", repo, "merge-base", "deliverable-branch", base)
	if err != nil {
		t.Fatalf("merge-base: %v", err)
	}
	anchor = strings.TrimSpace(out)
	// Fixture sanity: the anchor degenerated to the branch tip (the empty
	// branch diff's precondition — nothing collectable anywhere), and the
	// merge left the base tip a distinct commit the branch tip sits under.
	head, err := runGit(context.Background(), "-C", worktree, "rev-parse", "--verify", "-q", "HEAD")
	if err != nil {
		t.Fatalf("resolve the worktree HEAD: %v", err)
	}
	if anchor != strings.TrimSpace(head) {
		t.Fatalf("anchor %q is not the worktree HEAD %q — the fixture must leave the branch at its recorded base", anchor, strings.TrimSpace(head))
	}
	baseTip, err := runGit(context.Background(), "-C", repo, "rev-parse", "--verify", "-q", base)
	if err != nil {
		t.Fatalf("resolve the base tip: %v", err)
	}
	if strings.TrimSpace(baseTip) == anchor {
		t.Fatal("the base tip equals the branch tip — the hand merge must be a merge commit, not a fast-forward")
	}
	return worktree, repo, anchor
}

// legacyUncollectableMessage is the sentinel's pre-satisfied wording, byte
// for byte — the message the carriage probe must leave untouched whenever
// it does not confirm (a non-confirming answer, a failed probe). The
// satisfied wording extends this text; it never replaces it.
func legacyUncollectableMessage(wt, anchor string) string {
	return fmt.Sprintf("%s: worktree %s on branch %s: the round collected an empty worktree diff against HEAD and an empty whole-branch diff against the deliverable base %s (steps tried: git add -N -A; git diff HEAD; git diff %s...HEAD) — nothing is collectable for a reviewer round, so the run parks before spending one",
		ErrUncollectableDiff, wt, "deliverable-branch", anchor, anchor)
}

// shimMergeBaseAnswer installs a git shim that intercepts exactly the
// carriage probe's invocation — `merge-base --is-ancestor` — and answers
// with the forced exit code, passing every other invocation through to the
// real git binary (resolved before the shim takes over the PATH). It is the
// satisfied-wording pin's mutation face: on the same base-satisfied
// fixture, a probe that answers non-confirming must revert the message
// byte-for-byte — the probe's answer alone decides the wording.
func shimMergeBaseAnswer(t *testing.T, exitCode int) {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("resolve the real git binary: %v", err)
	}
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "-C" ] && [ "$3" = "merge-base" ] && [ "$4" = "--is-ancestor" ]; then
  exit %d
fi
exec %q "$@"
`, exitCode, realGit)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatalf("write the git shim: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// TestUncollectableDiffNamesBaseSatisfaction pins the satisfied wording's
// faces at the branch-diff collection's sentinel. A continued run whose
// preserved branch tip the repository's base branch already carries — the
// maintainer hand-merged the aborted snapshot into the base, then ran
// `daedalus continue` — parks with a message that names the satisfaction:
// the branch tip, the base branch and its sha, the restart futility (every
// restart against this base parks identically), and the hand-resolution
// path. The carriage probe is best-effort: a non-confirming answer or a
// failed probe leaves the existing message byte-for-byte. The sentinel,
// its classification, and the park decision are unchanged — the pin rides
// the same error the workflow already parks on.
func TestUncollectableDiffNamesBaseSatisfaction(t *testing.T) {
	ctx := context.Background()
	deliverable := "package feature\n\nfunc Feature() {}\n"

	t.Run("a base-carried branch tip names the satisfaction", func(t *testing.T) {
		wt, repo, anchor := handMergedWorktree(t, deliverable)
		base := fixtureBaseBranch(t, repo)
		tipOut, err := runGit(ctx, "-C", wt, "rev-parse", "--verify", "-q", "HEAD")
		if err != nil {
			t.Fatalf("resolve the worktree tip: %v", err)
		}
		tip := strings.TrimSpace(tipOut)
		baseShaOut, err := runGit(ctx, "-C", repo, "rev-parse", "--verify", "-q", base)
		if err != nil {
			t.Fatalf("resolve the base sha: %v", err)
		}
		baseSha := strings.TrimSpace(baseShaOut)
		if tip == baseSha {
			t.Fatal("the branch tip equals the base sha — the fixture must leave the two shas distinct, or the message's two-sha pin proves nothing")
		}

		_, err = collectBranchDiff(ctx, wt, anchor)
		if err == nil {
			t.Fatal("collection = nil error, want ErrUncollectableDiff over the base-satisfied empty-everywhere state")
		}
		if !strings.Contains(err.Error(), ErrUncollectableDiff.Error()) {
			t.Errorf("error = %v, want it to carry the ErrUncollectableDiff marker — the park's classifier is unchanged", err)
		}
		// The legacy story rides byte-for-byte: the satisfaction extends
		// the park reason, it never replaces it.
		if !strings.HasPrefix(err.Error(), legacyUncollectableMessage(wt, anchor)) {
			t.Errorf("error = %v, want the legacy branch/anchor/steps story preserved as the prefix", err)
		}
		for _, want := range []string{
			tip,
			base,
			baseSha,
			"is already carried by the repository's base branch",
			"the deliverable is already satisfied by the base",
			"a restart of this issue against this base parks identically",
			"resolve by hand",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error = %v, want the satisfied wording to carry %q", err, want)
			}
		}
	})

	t.Run("a non-confirming probe answer reverts the message byte-for-byte", func(t *testing.T) {
		// The same base-satisfied fixture as the satisfied pin, with the
		// probe's merge-base forced to answer non-confirming: the message
		// must come back byte-identical — the probe's answer alone decides
		// the wording, and the satisfied pin above fails exactly when this
		// answer is what the probe gives.
		wt, _, anchor := handMergedWorktree(t, deliverable)
		shimMergeBaseAnswer(t, 1)

		_, err := collectBranchDiff(ctx, wt, anchor)
		if err == nil {
			t.Fatal("collection = nil error, want ErrUncollectableDiff regardless of the probe's answer")
		}
		if want := legacyUncollectableMessage(wt, anchor); err.Error() != want {
			t.Errorf("error = %q, want the unchanged message byte-for-byte %q — a non-confirming probe must not touch the wording", err.Error(), want)
		}
	})

	t.Run("a failed probe leaves the message byte-for-byte", func(t *testing.T) {
		// The main checkout detached: the base branch is unresolvable
		// through the common dir, the probe's symbolic-ref fails, and the
		// best-effort contract leaves the message unchanged — a probe
		// failure must never error the collection nor reword the sentinel.
		wt, repo, anchor := handMergedWorktree(t, deliverable)
		fixtureGit(t, repo, "checkout", "--detach", "-q")

		_, err := collectBranchDiff(ctx, wt, anchor)
		if err == nil {
			t.Fatal("collection = nil error, want ErrUncollectableDiff regardless of the probe's failure")
		}
		if want := legacyUncollectableMessage(wt, anchor); err.Error() != want {
			t.Errorf("error = %q, want the unchanged message byte-for-byte %q — a failed probe must not touch the wording", err.Error(), want)
		}
	})

	t.Run("the satisfied wording collides with no other classifier", func(t *testing.T) {
		wt, _, anchor := handMergedWorktree(t, deliverable)
		_, err := collectBranchDiff(ctx, wt, anchor)
		if err == nil {
			t.Fatal("collection = nil error, want ErrUncollectableDiff")
		}
		// The workflow's park classifiers match these marker phrases by
		// substring across the worker→workflow boundary
		// (internal/workflows/pipeline.go), and the sentinel travels as
		// message text — any phrase inside it would re-route the park. The
		// sentinels are referenced, not re-literalized; the three provider
		// overflow literals mirror promptOverflowMarkers, which lives
		// across the import boundary (workflows imports activities, never
		// the reverse).
		for _, marker := range []string{
			ErrAPIExhausted.Error(),
			ErrAgentKilled.Error(),
			ErrAgentStuck.Error(),
			ErrAgentDetached.Error(),
			ErrAgentNoDelivery.Error(),
			ErrAgentSlotsBusy.Error(),
			ErrNoSuite.Error(),
			ErrSuiteRunnerMissing.Error(),
			ErrPromptOverWindow.Error(),
			"Prompt is too long",
			"context_length_exceeded",
			"maximum context length",
		} {
			if strings.Contains(err.Error(), marker) {
				t.Errorf("satisfied message contains the classifier marker %q — the park would re-route", marker)
			}
		}
	})
}

// TestCollectReviewDiffBranchHandoff pins the oversized contract's
// identical application to the fallback: a branch diff above the budget
// hands off to the file — complete and uncropped, with the branch-range
// provenance label riding the file the reviewer reads, not just the
// inline path — so a large committed deliverable is never cropped out of
// the review. The budget rides ContextTokensEnv (tokens/2*3); at 200
// tokens the budget is 300 bytes, and the provenance label alone (391
// bytes) already exceeds it.
func TestCollectReviewDiffBranchHandoff(t *testing.T) {
	t.Setenv(config.ContextTokensEnv, "200")
	ctx := context.Background()
	// Enough committed content to blow the small budget from the branch
	// side alone (the budget at this env is 300 bytes; the label alone is
	// ~390).
	deliverable := strings.Repeat("line of the committed deliverable\n", 40)
	wt, _, anchor := committedBranchFixture(t, deliverable)
	diff, handoff, err := collectReviewDiff(ctx, wt, anchor)
	if err != nil {
		t.Fatalf("collectReviewDiff: %v", err)
	}
	if diff != "" || handoff == nil {
		t.Fatalf("an oversized branch diff = (%d bytes inline, handoff %v), want the empty diff and a handoff", len(diff), handoff)
	}
	data, err := os.ReadFile(filepath.Join(wt, diffHandoffPath))
	if err != nil {
		t.Fatalf("read handoff file: %v", err)
	}
	body := string(data)
	if !strings.Contains(body, deliverable[:34]) {
		t.Errorf("handoff file = %q, want the complete branch diff in the file", body[:min(len(body), 200)])
	}
	if !strings.Contains(body, branchDiffProvenance(anchor)) {
		t.Errorf("handoff file = %q, want the provenance label in the file the reviewer reads", body[:min(len(body), 200)])
	}
	if !strings.Contains(handoff.Stat, "feature.go") {
		t.Errorf("handoff stat = %q, want the branch range's compact summary", handoff.Stat)
	}
}

// TestDiffDigestMatchesPresentedDiff pins the digest substrate (fix item
// 4): the digest hashes the same collection the reviewer was shown —
// provenance label included — so a fallback round's digest names the
// branch diff and the workflow's unchanged-diff swift path can never
// carry a verdict over an invisible change. The anchor-aware sibling runs
// the same substrate.
func TestDiffDigestMatchesPresentedDiff(t *testing.T) {
	ctx := context.Background()
	deliverable := "package feature\n"

	t.Run("the fallback digest is the presented branch diff's hash", func(t *testing.T) {
		wt, _, anchor := committedBranchFixture(t, deliverable)
		presented, _, err := collectReviewDiff(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("collectReviewDiff: %v", err)
		}
		got, err := diffDigest(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("diffDigest: %v", err)
		}
		sum := sha256.Sum256([]byte(presented))
		if got != hex.EncodeToString(sum[:]) {
			t.Errorf("diffDigest = %q, want the hash of the presented branch diff — a digest of the bare empty diff would let the next round swift-carry a verdict over a diff its reviewer never saw", got)
		}
		if got == emptyDiffDigest {
			t.Error("diffDigest = the empty-diff digest over committed work — the fallback is missing from the digest substrate")
		}
	})

	t.Run("the digest moves when branch commits land", func(t *testing.T) {
		wt, _, anchor := committedBranchFixture(t, deliverable)
		before, err := diffDigest(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("diffDigest: %v", err)
		}
		commitBranchWorktree(t, wt, "extra.go", "package extra\n")
		after, err := diffDigest(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("diffDigest after the commit: %v", err)
		}
		if after == before {
			t.Error("digest unchanged after a branch commit — the anchor-aware probe would never see the branch's evolution")
		}
	})

	t.Run("a clean anchored tree errors through the sentinel", func(t *testing.T) {
		// Branch tip == anchor, clean tree: the collection has nothing to
		// present and errors, and the digest — the same substrate — must
		// error with it. A digest that reported the empty-diff hash here
		// would let the swift path key a standing verdict on a round that
		// never had a diff.
		wt, anchor := emptyAnchoredWorktree(t)
		if _, err := diffDigest(ctx, wt, anchor); err == nil {
			t.Fatal("diffDigest = nil error, want the uncollectable sentinel the collection raises")
		}
	})

	t.Run("the anchor-aware activity is the same substrate", func(t *testing.T) {
		wt, _, anchor := committedBranchFixture(t, deliverable)
		viaActivity, err := DiffDigestActivity(ctx, wt, []string{anchor})
		if err != nil {
			t.Fatalf("DiffDigestActivity: %v", err)
		}
		direct, err := diffDigest(ctx, wt, anchor)
		if err != nil {
			t.Fatalf("diffDigest: %v", err)
		}
		if viaActivity != direct {
			t.Errorf("DiffDigestActivity = %q, diffDigest = %q — the workflow's probe must hash what the reviewer hashes", viaActivity, direct)
		}
	})
}

// TestRunJailedReviewerActivityPresentsBranchDiff pins the reviewer round
// end to end on the fallback (AC#1): a no-edit round with the recorded
// anchor runs the reviewer with the branch's committed work in its prompt
// — the provenance label alongside it — instead of the NO-DIFF contract
// that would route the round to NEEDS_MAINTAINER; the verdict travels
// with the digest of exactly the presented branch diff.
func TestRunJailedReviewerActivityPresentsBranchDiff(t *testing.T) {
	fakeHome(t)
	log := newStubLog(t)
	deliverable := "package feature\n\nfunc Feature() {}\n"
	wt, _, anchor := committedBranchFixture(t, deliverable)
	stubBin(t, "ai-jail", `printf 'The committed branch work stands as delivered.\nAPPROVED\n'; exit 0`)

	res, err := RunJailedReviewerActivity(context.Background(), ReviewInput{
		WorktreePath:          wt,
		Focus:                 "the implementation",
		Role:                  RoleDevReview,
		BaseDeliverableAnchor: anchor,
	})
	if err != nil {
		t.Fatalf("RunJailedReviewerActivity: %v", err)
	}
	if !res.Approved || res.NeedsMaintainer {
		t.Errorf("verdict = (approved %v, maintainer %v) with comments %q, want the round to complete normally on the branch diff", res.Approved, res.NeedsMaintainer, res.Comments)
	}
	// The prompt is staged through stdin like every jailed round's; the
	// delivered diff section must carry the committed deliverable and its
	// provenance label.
	var prompt string
	for _, call := range readCalls(t, log) {
		if len(call.Args) > 0 && call.Args[0] == "--worktree" && call.Stdin != "" {
			prompt = call.Stdin
		}
	}
	if prompt == "" {
		t.Fatal("the reviewer round never ran — read the stub log for the ai-jail invocation")
	}
	for _, want := range []string{"func Feature()", "Note on this diff's provenance"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("reviewer prompt = %q, want it to carry the branch diff's %q", prompt[:min(len(prompt), 400)], want)
		}
	}
	if strings.Contains(prompt, "has NO DIFF") {
		t.Errorf("reviewer prompt = %q, want no NO-DIFF contract over a presented branch diff", prompt[:min(len(prompt), 400)])
	}
	// The verdict's digest is the presented branch diff's — the swift
	// review's carry decision stands on the diff the reviewer actually
	// saw.
	presented, _, err := collectReviewDiff(context.Background(), wt, anchor)
	if err != nil {
		t.Fatalf("collectReviewDiff: %v", err)
	}
	sum := sha256.Sum256([]byte(presented))
	if res.DiffDigest != hex.EncodeToString(sum[:]) {
		t.Errorf("DiffDigest = %q, want the presented branch diff's sha256", res.DiffDigest)
	}
}

// TestRunJailedReviewerActivityAnchorExemptions pins R4's carry-over: the
// hand-off claim review and the plan review never receive the anchor —
// their empty diff is the design, and their prompts keep their own
// verification contracts over any fallback — while the ordinary
// unanchored review keeps the pre-fallback collection. On a branch with
// committed work the exemption is exactly what keeps these rounds on
// their design: no branch diff, no provenance label, the empty diff as
// the thing under review. (The unanchored blind-halt state's own pin and
// the uncollectable sentinel's end-to-end routing live beside the
// detector's trio in agentsession_test.go.)
func TestRunJailedReviewerActivityAnchorExemptions(t *testing.T) {
	for _, c := range []struct {
		name        string
		claimReview bool
		planReview  bool
		anchor      bool
		promptWant  string
	}{
		{"the claim review keeps its contract", true, false, true, "NO DIFF — by design, not by failure"},
		{"the plan review keeps its contract", false, true, true, "NO DIFF — by design, not by failure"},
		{"the ordinary unanchored review keeps the NO-DIFF guard", false, false, false, "has NO DIFF"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeHome(t)
			log := newStubLog(t)
			wt, _, anchor := committedBranchFixture(t, "package feature\n")
			stubBin(t, "ai-jail", `printf 'nothing to judge\nNEEDS_MAINTAINER\n'; exit 0`)

			in := ReviewInput{
				WorktreePath: wt,
				Focus:        "the implementation",
				Role:         RoleDevReview,
				ClaimReview:  c.claimReview,
				PlanReview:   c.planReview,
			}
			if c.anchor {
				// The exemption rides inside the activity: the claim and
				// plan rounds drop the anchor themselves (the anchor rides
				// the input, the activity refuses to use it).
				in.BaseDeliverableAnchor = anchor
			}
			res, err := RunJailedReviewerActivity(context.Background(), in)
			if err != nil {
				t.Fatalf("RunJailedReviewerActivity: %v", err)
			}
			if !res.NeedsMaintainer {
				t.Errorf("NeedsMaintainer = false (comments %q), want the exempt round to reach the reviewer with its empty diff as designed", res.Comments)
			}
			var prompt string
			for _, call := range readCalls(t, log) {
				if len(call.Args) > 0 && call.Args[0] == "--worktree" && call.Stdin != "" {
					prompt = call.Stdin
				}
			}
			if prompt == "" {
				t.Fatal("the reviewer round never ran")
			}
			if !strings.Contains(prompt, c.promptWant) {
				t.Errorf("prompt = %q, want %q — the exempt framing must rule the round", prompt[:min(len(prompt), 400)], c.promptWant)
			}
			for _, ban := range []string{"func Feature()", "Note on this diff's provenance"} {
				if strings.Contains(prompt, ban) {
					t.Errorf("prompt = %q, want no %q on an exempt round", prompt[:min(len(prompt), 400)], ban)
				}
			}
			// R4: the exemption leaves the collection empty, and the empty
			// digest is what travels with the verdict.
			if res.DiffDigest != emptyDiffDigest {
				t.Errorf("DiffDigest = %q, want the empty-diff digest — the exempt round's diff is empty by design", res.DiffDigest)
			}
		})
	}
}

// TestCreateWorktreeActivityRecordsDeliverableAnchor pins the anchor
// recording (fix item 1): a continued run — BaseBranch set — records the
// merge-base of its branch against the repository's checked-out branch as
// BaseDeliverableAnchor, computed while the run's branch tip stands
// (before the aborted ref is deleted); a fresh run records none (its
// merge-base degenerates to BaseHead).
func TestCreateWorktreeActivityRecordsDeliverableAnchor(t *testing.T) {
	ctx := context.Background()

	t.Run("a continued run records the merge-base anchor", func(t *testing.T) {
		// The derived worktree path lands under the (faked) home, so the
		// linked worktree the activity registers lives inside the test's
		// sandbox, never in a real ~/.daedalus.
		fakeHome(t)
		// The repository: one base commit on the checked-out branch, then
		// an aborted/ branch carrying preserved work — the shape
		// `daedalus continue` hands the activity. The main checkout ends
		// back on its base branch, the checked-out branch the anchor's
		// merge-base runs against.
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		base := fixtureBaseBranch(t, repo)
		fixtureGit(t, repo, "checkout", "-q", "-b", "aborted/issue-42")
		if err := os.WriteFile(filepath.Join(repo, "preserved.go"), []byte("package preserved\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		fixtureGit(t, repo, "add", "-A")
		fixtureGit(t, repo, "-c", "user.name=daedalus", "-c", "user.email=daedalus@local", "commit", "-q", "-m", "daedalus: workflow closed without approval")
		out, err := runGit(ctx, "-C", repo, "merge-base", "aborted/issue-42", base)
		if err != nil {
			t.Fatalf("merge-base: %v", err)
		}
		wantAnchor := strings.TrimSpace(out)
		fixtureGit(t, repo, "checkout", "-q", base)

		created, err := CreateWorktreeActivity(ctx, WorktreeInput{
			RepoPath:   repo,
			TaskQueue:  "daedalus",
			IssueID:    "42",
			BranchName: "feat/issue-42-123",
			BaseBranch: "aborted/issue-42",
		})
		if err != nil {
			t.Fatalf("CreateWorktreeActivity: %v", err)
		}
		if created.BaseDeliverableAnchor != wantAnchor {
			t.Errorf("BaseDeliverableAnchor = %q, want the merge-base %q against the repo's base branch", created.BaseDeliverableAnchor, wantAnchor)
		}
		if created.BaseHead == "" {
			t.Error("BaseHead = empty, want the continued branch's starting tip")
		}
		// The anchor must survive the aborted ref's deletion — it is
		// recorded before the ref is dropped, and the merge-base ran
		// against the repo's base branch, which survives it.
		if _, err := runGit(ctx, "-C", repo, "rev-parse", "--verify", "--quiet", "refs/heads/aborted/issue-42"); err == nil {
			t.Error("the aborted ref survived creation — the anchor must be recorded before it is deleted")
		}
		if _, err := runGit(ctx, "-C", repo, "rev-parse", "--verify", "--quiet", created.BaseDeliverableAnchor); err != nil {
			t.Errorf("anchor %q no longer resolves after the aborted ref was dropped: %v", created.BaseDeliverableAnchor, err)
		}
		// End to end: the recorded anchor makes the CREATED worktree's
		// no-edit round surface the preserved commit the continuation was
		// built on — the collection runs where the run's rounds run.
		diff, _, err := collectReviewDiff(ctx, created.WorktreePath, created.BaseDeliverableAnchor)
		if err != nil {
			t.Fatalf("collectReviewDiff: %v", err)
		}
		if !strings.Contains(diff, "package preserved") {
			t.Errorf("collected diff = %q, want the preserved deliverable through the recorded anchor", diff)
		}
	})

	t.Run("a fresh run records no anchor", func(t *testing.T) {
		fakeHome(t)
		repo := gitRepoWithCommit(t, map[string]string{"README.md": "base\n"})
		out, err := CreateWorktreeActivity(ctx, WorktreeInput{
			RepoPath:   repo,
			TaskQueue:  "daedalus",
			IssueID:    "42",
			BranchName: "feat/issue-42-123",
		})
		if err != nil {
			t.Fatalf("CreateWorktreeActivity: %v", err)
		}
		if out.BaseDeliverableAnchor != "" {
			t.Errorf("BaseDeliverableAnchor = %q, want none — a fresh run's merge-base degenerates to BaseHead and the fallback would only re-read the same empty diff", out.BaseDeliverableAnchor)
		}
		if out.BaseHead == "" {
			t.Error("BaseHead = empty, want the fresh branch's starting sha")
		}
	})
}
