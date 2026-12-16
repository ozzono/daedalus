# Self-hosted slim coding report

Scope: the Daedalus / hands / tenor work used to run slim coding on small
self-hosted models, plus the Dino bootstrap evidence.

## Runtime and model choices

- `wa-termo` was established as the reference Daedalus deployment: hands as
  the agent face, local relay to Colibri/oMLX, explicit long timeouts, slim
  enabled, and a serving model reused as the parser where appropriate.
- Qwen2.5-Coder-7B variants were rejected for Dino because oMLX returned
  pseudo-tool-call text instead of native `tool_calls`; this made them unusable
  for hands dev/review rounds.
- `Qwen3.8-9B-Distill-MLX-4bit-mtp` passed native-tool-call and thinking-toggle
  probes and became Dino's coding/review/parser model. A separate healthy run
  produced a complete project, proving the model can work on this stack.
- Small-model constraints were recorded: long cold-prefill prompts are slow,
  Colibri's practical cold-prefill envelope is roughly 5k tokens, and worker
  restarts are required after model/context/config edits.

## Tool-call and slim-flow changes

- The Daedalus loopback slim tool relay was implemented and tested. It can lift
  one exact whole-body JSON tool object from model text into a native tool-call
  SSE stream through a configured parser model; prose, multi-block text,
  unknown tools, and parser failures pass through unchanged.
- Relay arming is gated on `slim.enabled`, `slim.parser_model`, and an OpenAI
  upstream. It is not a universal text-to-tool executor.
- Worktree pinning was added so hands edits land in the actual run worktree
  rather than an ambiguous folder-grant mount.
- The slim parse prompt was tightened to make parsing transcription-only: it
  must not write code or touch files, and target files are data, not write
  destinations for the parser.
- The slim plan prompt was corrected to reflect that write creates parent
  directories, while removing the false claim that no tool can do so.
- Planner/parse mount-note scope and a prose-first planner flag were filed to
  stop mount-path confusion and prevent hands' no-tool watchdog from nudging a
  prose planner into implementation. These are separate from the sampler fix.
- Hands-side sampler argument reception landed and Daedalus now stages sampler
  values as repeatable `--sampler k=v` argv flags on fresh hands rounds.

## Sampler and context protections

- Slim sampler prevention is merged. `slim.enabled: true` arms defaults without
  extra config: `temperature=0.7`, `min_p=0.05`,
  `repetition_penalty=1.1`, and `no_repeat_ngram_size=20`.
- Config fields can override individual knobs, but activation does not require
  sampler entries in the project config.
- The pi context clamp was diagnosed: if staged context does not cover prompt +
  safety reserve + output, `max_tokens` can fall to 1 and produce degenerate
  parse replies. The sizing rule and worker-restart requirement were recorded.
- A hands repetition-tail crop/recovery change and tenor/oMLX server-side
  sampler/context/stream safeguards were identified, but are not all landed.

## Observed Dino flow

Workflow: `dino-slim-bootstrap`  
Execution: `01a1d7f3-f1f7-7dfd-ac1b-248177d89238`

Round `01a1dad1...` generated a prose Phase 1 plan, repeated it, then failed
with `no tool call in 2 consecutive turns and nothing delivered`.

Round `01a1dae7...` began with a structured JSON task array containing valid
IDs, descriptions, acceptance criteria, and correct repository-relative paths:

```json
{"id":2,"type":"implement","target_files":["internal/engine/state.go","internal/engine/tick.go","internal/engine/collision.go","internal/engine/renderer.go"]}
```

That was enough to enter hands execution; plan parsing did not fail. Afterward,
hands invented malformed paths such as:

```text
.daedalus-foldes/terminal-dino/internal/engine/state.go
.daedalus-foldos/terminal-dino/internal/engine/tick.go
.daedalus-folderes/terminal-dino/internal/engine/tick.go
```

It then wrote large invalid/conflicting Go files, reacted to syntax errors with
more rewrites, and ended without delivery. The sampler prevention was already
present, so this incident was not a repetition-loop failure.

## Current conclusion

The self-hosted coding path has the important model, relay, parser, worktree,
context, and sampler pieces in place. The remaining failure mode is execution
discipline and prompt isolation, not plan parsing or sampler activation.

Do not parse every model response into executable tool calls. Keep planner
output conversion strict; pass only a validated task schema into hands; enforce
an allowlist of target paths and tool-argument schemas; require compile/test
checkpoints; and stop after repeated malformed writes. A narrow salvage parser
may recognize one exact JSON tool-call object, but arbitrary prose must remain
non-executable.

