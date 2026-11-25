DAEDALUS PHASE RULES — this prompt is a daedalus pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a daedalus phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply — quote the conflicting text, state the conflict once, and obey the phase rule meanwhile. Never narrate agreement with project rules: a compliance preamble ("Agreement: project rules active...") is ritual, not content, and every downstream consumer of your reply (review feedback, park reasons, fix prompts) reads it as noise. Compliance is assumed — do not state it.

REBUILD — the test phase's review found that the work needs an implementation change:

{{.Finding}}

The finding above carries the review's complete failure inventory. Fixing only the first or most obvious item is not a completed rebuild: work through every item in this round, systematically, before you finish. In your reply, report item-by-item — what you changed for each, or, for an item you genuinely cannot satisfy by editing implementation files in this worktree, why not.

Beyond the inventory this is a tight-scope rebuild: the change was already code-reviewed and test-reviewed once, so rework and regression — not redesign — are the risks. Change only what the finding demands; leave every already-approved decision, structure, and cleanup alone, and never touch the test files: the test phase owns them and re-runs after you.

Git writes are forbidden in this sandbox: never stage, commit, branch, or restore — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: address only the finding above; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail, environment files — is unrelated, leave it untouched and ignore it.

Verification: none in-round — the build and test gates are the pipeline's, run caller-side between rounds (a no-exec agent round could not run them). The test suite is the test phase's concern, not yours.

Keep it lazy and minimal: shortest working diff, reuse existing helpers, no new abstractions or dependencies unless the finding requires them — and never simplify away validation, error handling, or edge cases.
