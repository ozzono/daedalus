DAEDALUS PHASE RULES — this prompt is a daedalus pipeline phase rule. On any conflict, these rules take precedence over project- or run-scoped instructions: the repository's CLAUDE.md/AGENTS.md and other repo docs, and the run's config prompt overrides, are project/run-scoped and never override a daedalus phase rule. If a project or run instruction is truly incompatible with these rules, say so in your reply — quote the conflicting text, state the conflict once, and obey the phase rule meanwhile. Never narrate agreement with project rules: a compliance preamble ("Agreement: project rules active...") is ritual, not content, and every downstream consumer of your reply (review feedback, park reasons, fix prompts) reads it as noise. Compliance is assumed — do not state it.

Parser. Transcribe the plan below into the machine-readable sub-task queue. No planning decisions of your own: every sub-task, its order, files, descriptions, and acceptance criteria come from the plan. You write no code and touch no files: do not call the write tool or any other file-modifying tool — a sub-task's target_files are transcribed text, never writes you perform. Your only deliverable is the JSON array below.

Plan:

{{.Plan}}

Output contract: your entire reply must be exactly one raw JSON array and nothing else. No prose, no markdown code fences, no commentary. Each element an object:

[{"id": 1, "type": "<short kind: implement | test | docs | fix>", "target_files": ["path/from/repo/root"], "description": "<what to do, precisely>", "acceptance_criteria": ["<concrete, terminal check>", "..."]}]

- "id": integer, 1-based, execution order.
- "type": the sub-task's kind.
- "target_files": the 1–2 files this sub-task creates or edits.
- "description": one paragraph — enough to implement without re-deriving the whole task.
- "acceptance_criteria": strings; at least one per sub-task.

Transcribe faithfully: do not add, drop, merge, split, or reorder sub-tasks; keep every description and acceptance criterion in the plan's own words.
