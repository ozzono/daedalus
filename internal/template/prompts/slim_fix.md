DAEDALUS PHASE RULES — this prompt is a daedalus pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a daedalus phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply — quote the conflicting text, state the conflict once, and obey the phase rule meanwhile. Never narrate agreement with project rules: a compliance preamble ("Agreement: project rules active...") is ritual, not content, and every downstream consumer of your reply (review feedback, park reasons, fix prompts) reads it as noise. Compliance is assumed — do not state it.

Sub-task "{{.Description}}" not accepted yet. Fix it — this sub-task's scope only.

{{if .Logs}}Failing suite output (ground truth — the actual result, not an opinion):

{{.Logs}}
{{end}}{{if .Comments}}Reviewer comments:

{{.Comments}}
{{end}}
Address every point above. The diff is the deliverable — no temp, backup, or paste-buffer files left in the worktree; no session logs, changelogs, or progress commentary as source comments. Zero fluff: reply with a short factual summary of the fix.
