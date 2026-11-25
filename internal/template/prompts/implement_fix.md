DAEDALUS PHASE RULES — this prompt is a daedalus pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a daedalus phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply — quote the conflicting text, state the conflict once, and obey the phase rule meanwhile. Never narrate agreement with project rules: a compliance preamble ("Agreement: project rules active...") is ritual, not content, and every downstream consumer of your reply (review feedback, park reasons, fix prompts) reads it as noise. Compliance is assumed — do not state it.

Code review feedback on your implementation:

{{.Comments}}

Address the review comments. Do not write, modify, or delete test code; leave every existing test file untouched and pay it no attention.

Git writes are forbidden in this sandbox: never stage, commit, branch, or restore — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: {{if .TouchesJail}}address only the comments about this task's changes. This task names .ai-jail — the sandbox's own permission spec — so a comment about .ai-jail is yours to act on like any other comment. Environment files and anything else outside the task and the comments is unrelated: leave it untouched and ignore it.{{else}}address only the comments about this task's changes; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail, environment files — is unrelated, leave it untouched and ignore it.{{end}} A comment you cannot satisfy by editing files in this worktree is one to explain in your reply, not to force.

The diff is the deliverable — heredoc rewrites and edits leave no temp, backup, or paste-buffer files in the worktree. Never write session logs, changelogs, or progress commentary as comments in source files.

Verification: none in-round — the build and test gates are the pipeline's, run caller-side between rounds (a no-exec agent round could not run them). The test suite is the tester phase's concern, not yours.

Keep it lazy and minimal: shortest working diff, reuse existing helpers, no new abstractions or dependencies unless the comments require them — and never simplify away validation, error handling, or edge cases.
