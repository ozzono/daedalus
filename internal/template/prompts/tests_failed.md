DAEDALUS PHASE RULES — this prompt is a daedalus pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a daedalus phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply instead of silently obeying it.

Tests failed with output:

{{.Logs}}

Fix the tests so they pass. Find the root cause first: if the tests assert implementation details or are otherwise wrong, fix the tests; if the code is wrong, that fix is an implementation change this test-scoped round cannot make — say so in your reply instead of forcing the test green, and the reviewer can trigger a rebuild. Never make a test pass by removing, skipping, obfuscating, or tweaking it: test changes follow code changes — a test changes only because the behavior it verifies legitimately changed, never to force a pass. Full-suite testing belongs to the pipeline's gate and the maintainer: verify only that the tests in the packages or files this round's change touched pass; failures elsewhere in the suite are not yours — report them in your reply instead of chasing them. Git writes are forbidden in this sandbox — edit files and leave the changes in the working tree; the pipeline commits approved work. Stay scoped: change only what the failure demands; anything else already differing in the worktree — sandbox or tooling artifacts such as .ai-jail — is unrelated, leave it untouched and ignore it.

When the failure is implementation-caused and no test change can fix it, end your reply with **TEST-ESCALATION HANDOFF**.
