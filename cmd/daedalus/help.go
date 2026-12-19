package main

// usage is the root help screen, printed for -h/--help/help and on any
// argument error.
var usage = `Daedalus — A local, sandboxed AI developer agent control plane.

USAGE
  daedalus [global-flags] <command> [subcommand|arguments] [flags]

WORKFLOW COMMANDS
  run         Start an implementation pipeline for an issue
              flags: -w -d -p -cli -folder -dep -task -f -a --skip-preflight
  continue    Resume a closed, failed, or parked session
              flags: -d -cli
  guide       Send operator instructions to a running pipeline
              flags: none
  attach      Reconnect to an in-flight or completed pipeline
              flags: none
  list        Display past and current sessions on the task queue
              flags: none
  status      At-a-glance activity: active runs (queued count broken out) and live workers, or idle
              flags: -v
  log         Show a session's captured task log (~/.local/state/daedalus/<workflow-id>.log)
              flags: --status -cot -cot-n
  wipe        Erase a session's disk work entirely (worktree, branches, logs)
              flags: --yes

WORKER COMMANDS
  worker      Manage the Temporal worker daemon (start, stop, status, restart, foreground, wakeup, report)
              flags: -c -t --all -f per sub-action; "worker <action> --help" is exhaustive
  dash        Manage the host metrics daemon — the usage relay, ledger, and dashboard
              (start, stop, restart, status, list, foreground)

UTILITY COMMANDS
  init        Generate a fully commented config-example.yaml file
              profiles: prompt slim; "init prompt <dir>" scaffolds a
              prompt-override directory (samples + README)
  config      Print the active configuration (resolved path + every field)
              flags: none
  version     Print the version and exit
              flags: none
  completion  Print the bash or zsh tab-completion script (eval into your rc)
              arguments: bash|zsh

GLOBAL FLAGS
  -c, --config <path>   Path to config file (./config.yaml, ./.daedalus/config.yaml, or ~/.config/daedalus/config.yaml);
                        rejected by log and the record-driven daemon commands (worker status, worker restart <worker>|all,
                        dash status, dash stop, dash list)
  -v, --version         Print version and exit (after "status": verbose detail)
  -h, --help            Show this help message

EXAMPLES
  $ daedalus run ./my-repo 42 "Add /health endpoint"
  $ daedalus guide daedalus-42 "Focus on the database migration first"
  $ daedalus worker restart all
  $ daedalus log daedalus-42

Use "daedalus <command> --help" for detailed information about a command,
and "daedalus worker <action> --help" for a worker sub-action's flag rules.
`

// dashHelp is the dash subcommand's detailed screen — the host metrics
// daemon's management surface. The pre-dash "metrics" spelling maps to the
// same text: it still dispatches and prints help identically as a hidden
// compatibility alias, but is never offered by completion or the root
// usage screen.
var dashHelp = `daedalus dash — manage the host metrics daemon: the usage relay, the
ledger, and the dashboard listener. The pre-dash "metrics" spelling
remains accepted as a hidden compatibility alias.

USAGE
  daedalus [-c config.yaml] dash [start|stop|restart|status|list|foreground]
  daedalus [-c config.yaml] dash start|restart [--no-auth|--reset-pw]

The daemon hosts two listeners. The relay binds 127.0.0.1:<relay_port>
(default 7778): the reverse proxy every metrics-enabled worker's provider
rounds stage their calls onto, where the usage ledger is written. The
dashboard binds :<port> (default 7777) and serves the browser UI's routes
(/, /workers, /runs, /runs/<id>/<run>, /new, /metrics). The daemon is
host-global — one per machine, its ports read from the config of the start
(or restart) that launched it — while per-project configs only decide
whether their workers participate (metrics.enabled).

ACTIONS
  start         (default) Run the daemon detached: logs append to
                ~/.local/state/daedalus/metrics.log, the pid lives in
                ~/.local/state/daedalus/metrics.pid. The dash key
                (password) is prompted for hidden first — see THE DASH
                KEY below; --no-auth skips the ask.
  stop          Terminate the daemon (SIGTERM) and clear its pid file. The
                ledger persists in the shared metrics db; only
                storage_backend: memory (the in-process mode) loses the
                recorded rows on stop.
  restart       Stop + start with the config the restart is invoked with
                (the ports re-read from disk). The dash key prompt runs
                on the fresh start; --no-auth skips the ask.
  status        Print the daemon's pid, its two ports, its version, and how
                fresh its published status file is. Record-driven: works
                from any directory, no config.
  list          Query the live ledger: recent provider calls, newest first,
                with per-call token counts and round attribution.
                Record-driven too — the endpoint is the daemon's published
                relay port, so it works from any directory, no config.
  foreground    Run attached to this terminal — the daemon child's mode, and
                the way to debug a daemon that will not start. The dash key
                arrives as DAEDALUS_DASH_KEY in the environment (set by a
                prompting start/restart); without it a password-protected
                store boots locked — unlock on the Keys screen.

START FLAGS
  --no-auth     Skip the dash key (password) prompt: a fresh store boots
                plaintext, a password-protected one boots locked — no
                key reads, saves, or serving until it is unlocked on the
                Keys screen (or the daemon restarts prompted).
  --reset-pw    Replace the dash password: prompt the new password twice
                (hidden; never the old one), wipe the stored managed
                keys, and seal the store fresh under the new password.
                Seats and assignments survive whole; the operator
                re-enters keys through the dashboard afterward. A store
                with no db yet is created sealed; a store still wearing
                a legacy <db>.masterkey/<db>.masterbox sidecar is
                migrated by this flag (the sidecars are removed).
                --no-auth and --reset-pw are contradictory and cannot
                be combined.

LIST FLAGS
  --worker <name>   Only this worker's entries.
  --page <n>        The page to print (default 1; 50 entries per page).
  --json            Emit the page as JSON instead of a table.

THE DASH KEY (PASSWORD)
The managed keys rest sealed under sha256(password) — the dash password is
the cipher key itself, no salt, no KDF stretch, no master key, no sidecar
files. "dash start" and "dash restart" prompt for it hidden (nothing on the
command line, nothing in shell history): on a fresh store the answer is
optional — blank boots plaintext, a typed password seals the store; on a
password-protected store it unlocks (a wrong answer re-asks, a blank
aborts). Any string is accepted, no policy. The unlock lasts until the
daemon restarts — one entry per boot. Once a password exists, it gates the
Keys screen and workers and seats can spend keys only while the daemon runs
unlocked (--no-auth or a lost prompt means locked, refused loud). Seat
secrets are plaintext columns: a seat's secret is stored and served raw,
and a seat may bind no key at all (the Keys screen shows an empty binding
cell until one is picked). The Keys screen offers setting the password
whenever none is set and unlocking a locked store. To replace an existing
password, daedalus dash restart --reset-pw prompts a new one twice,
wipes the stored managed keys, and seals fresh (seats and assignments
survive); a store still carrying a legacy <db>.masterkey/<db>.masterbox
sidecar refuses to boot until that flag is run.

SERVING POSTURE
The relay binds 127.0.0.1 — its listener is unreachable off-host — while
its forwards go wherever the registered upstreams point: a cloud provider
receives the rounds' traffic from the daemon instead of the rounds.
Restoring a round's real API key requires the registration's secret token
— a loopback caller cannot spend a worker's key with a forged attribution
key. The dashboard binds all interfaces with no authentication — any LAN
peer can read every run's data and start runs. That is the accepted
posture for a local tool on a trusted LAN; do not expose the port further.
The dash password adds one gate to that posture: the Keys screen's
credential reads, writes, and key-serving all refuse while the store is
locked. Runs, workers, and metrics views stay open either way.

Workers with metrics on — the default; only an explicit enabled: false
opts out — gate their start on the relay (an unreachable daemon fails the
worker start, naming the port and the remedy) and register their provider
upstreams with it, so their rounds' token usage lands in the ledger
attributed per round.

EXAMPLES
  $ daedalus dash start
  $ daedalus dash restart --no-auth
  $ daedalus dash start --reset-pw
  $ daedalus dash list --worker my-worker --page 2
`

// commandHelp holds the per-command help screens behind
// "daedalus <command> --help": the argument, flag, and edge-case detail
// behind the root screen's one-line flag hints (progressive disclosure).
// The init
// screen also carries the configuration reference table. Every dispatch
// command carries an entry here, and the shell completion (completion.go)
// reads the keys as its command list — a new command is help-screened and
// completed from this one table.
var commandHelp = map[string]string{
	"run": `daedalus run — start an implementation pipeline for an issue.

USAGE
  daedalus [-c config.yaml] [-w workflow] run [-d] [-p prefix] [-cli agent] [-dep workflow-id] [-task path] [--skip-preflight] <repo-path> <issue-id> "<prompt>"
  daedalus [-c config.yaml] run -a <workflow-id> ["<prompt>"]   (append mode)

ARGUMENTS
  <repo-path>    Path to the repository the pipeline works in. When the repo
                 carries .daedalus/config.yaml, that file replaces the
                 default config outright for this run (no field merging);
                 an explicit -c/--config still wins over it. This argument
                 anchor beats the working directory's own ./.daedalus/
                 config.yaml (see "daedalus init --help"), so running
                 against another repo from inside a configured one configures
                 the run for the target repo.
  <issue-id>     Issue identifier: scopes the session's workflow id and branch.
  "<prompt>"     The full task description. Pass -f/--file <path> to read it
                 from a file instead — either the argument or the file, never both.

FLAGS
  -w, --workflow <name>   Workflow (flow) to run (default: feature-dev;
                          available: ` + workflowNames() + `). dev-only runs
                          implementation ↔ code review and lands without any
                          test-phase execution; slim is the micro-stepped
                          atomic loop for limited self-hosted models (also
                          config-gated: slim.enabled: true reroutes a
                          defaulted -w to it); investigate is
                          docs-only (analysis written as documentation, no code
                          changes); test-only modifies test files only, with
                          coverage reported per round; refactor changes
                          production code with the test suite frozen and green;
                          bug-fix is test-first (the diff must carry a test
                          that fails on the pre-fix code). Each flow's write
                          scope is verified structurally before its work is
                          finalized — an out-of-scope diff parks the run.
  -d, --detach            Start the pipeline and return immediately instead of
                          blocking until it finishes; "daedalus attach" reconnects.
                          Fresh runs and continue only — rejected in append mode.
                          Without it, pressing d while the run waits detaches the
                          same way — the run keeps executing server-side.
  -p, --prefix <prefix>   Name this run's preserved branch
                          <prefix>/issue-<id>-<timestamp>, overriding the config's
                          branch_prefix (the issue part of the name stays as given).
                          Fresh runs only — rejected in append mode.
  -cli, --cli <agent>     Jailed agent for this run: claude, opencode, pi,
                          aider (deprecated), or codex. Overrides the
                          config's agent; travels with the run's workflow
                          input, so it applies on whichever worker serves
                          the queue. Fresh runs and continue only — rejected
                          in append mode; on continue it overrides the agent
                          inherited from the original run.
  -folder, --folder <path>
                          Grant this run read-write access to a host folder
                          (repeatable). Each is mounted into the jailed
                          rounds' sandbox at .daedalus-folders/<basename> and
                          named in the opening prompt, so the run can do
                          brief-mandated bookkeeping outside the repo (update
                          a shared done-index, retire its own task file).
                          Fresh runs only — rejected in append mode; a
                          running pipeline's grants are already fixed.
  -dep, --depends <workflow-id>
                          Chain this run behind another: the run waits in the
                          pending status — no worktree, branch, or agent round,
                          no spend — until the named dependency finishes
                          approved, then starts its worktree from the
                          dependency's preserved branch (the opening prompt
                          stays a fresh task, not a continuation). A dependency
                          that stops without approval (failed, parked,
                          canceled, timed out, wiped) fails the run before
                          anything was started — unless the config's
                          dependency section releases it: a fallback_branch
                          (default: the branch you submitted from; an
                          explicitly named branch is verified to exist at
                          submit) plus the
                          skip flags (each off by default) turn that
                          refusal into a release onto the fallback branch; a
                          paused dependency is never skipped — the gate waits
                          ("temporal workflow unpause" resumes it). Chains
                          compose (run-c depends
                          on run-b, which depends on run-a); a dependency that
                          is already approved at submit skips the wait
                          entirely. The id is verbatim from "daedalus list";
                          the dependency must run on this config's task queue,
                          and on the same repository this run targets — the
                          chain checks the queue, not the repo, so a
                          same-queue dependency from another repo waits out
                          its gate and then fails at worktree creation with
                          a raw git error (its preserved branch exists only
                          in its own repo).
                          Fresh runs only — rejected in append mode.
  -task, --task <path>    Record the task file this run works from: the path
                          travels with the run's workflow input and stamps
                          the run's DaedalusTaskFile visibility attribute,
                          so the run is queryable by its task doc. Record
                          only — unlike -f/--file it never replaces the
                          "<prompt>" argument and carries no folder grants.
                          Fresh runs only — rejected in append mode.
  -dep-force, --dep-force Release this one chain past a dependency that
                          already stopped without approval — parked, failed,
                          timed out, canceled, terminated — whatever the
                          config's skip flags say (the fallback branch is
                          resolved even with the dependency section disabled,
                          since a forced release needs somewhere to land). A
                          vanished dependency id still refuses — that is a
                          broken submit, not a state to move past. Requires
                          -dep/--depends; fresh runs only — rejected in
                          append mode.
  --skip-preflight        Open the run even when the preflight gate's baseline
                          suite is red: the suite still runs and the red result
                          stays on record (task log + history), but the run
                          proceeds instead of parking — a red baseline is the
                          run's stated premise, and the flow's own suite
                          gating is the expected route for the fix it calls
                          for. Landing the run still requires a green suite:
                          finalize is unchanged. Default runs (no flag) park on
                          a red baseline, as before. Fresh runs only —
                          rejected in append mode.
  -f, --file <path>       Read the task description from a file. A glob pattern
                          (e.g. notes/*.md) expands to every matching file,
                          concatenated in lexical order. The file's containing
                          folder is also granted read-write (see -folder), so
                          the run can retire the brief itself; a glob whose
                          directory part carries metachars cannot be granted.
  -a, --append <id>       Append mode: target an already-running pipeline instead
                          of starting a new run — the prompt is folded into the
                          agent's next fix round (same as "daedalus guide").
                          -f works here too (the prompt only — it grants no
                          folder); -d, -p, and -folder are rejected: the run
                          keeps what it started with.

PREFLIGHT
Before dispatching, run checks two things, in order. First, the target
repo must be clean: with uncommitted changes (staged, unstaged, or
untracked), run prints them and asks for confirmation — only "y"/"yes"
proceeds; anything else (or a closed stdin) cancels before any workflow,
branch, or worktree is created, and before any worker is started. Second,
the worker serving this config (worker_id, else task_queue — the same
worker "worker status" reports on) must be running: when it is not, run
starts it (the "worker start" daemon, untyped — both pollers) and waits
for it to come up; a start that never comes up fails the run with a clean
error instead of silently queueing the workflow. Append mode runs the
worker check only: it targets an already-running pipeline and never
touches the repo.

EXAMPLES
  $ daedalus run ./my-repo 42 "Add /health endpoint"
  $ daedalus run -d ./my-repo 43 "Refactor the config loader"
  $ daedalus run -a daedalus-42 "Also cover the migration in tests"

The printed workflow id (<task-queue>-<issue-id>, flow-scoped as
<task-queue>-<flow>-<issue-id> for flows other than feature-dev) is what
"attach", "guide", and "continue" address (also visible in "temporal
workflow list"). Runs started before the "-issue-" infix was dropped keep
their old ids — every id is taken verbatim, old and new coexist.
`,
	"continue": `daedalus continue — resume a closed session under a new prompt.

USAGE
  daedalus [-c config.yaml] continue <workflow-id> "<prompt>"

Resume a closed session (canceled, failed, or parked — an API-exhaustion
halt past its hourly heartbeats, or a reviewer NEEDS_MAINTAINER halt on an
impossible task): the aborted attempt's work, preserved on its aborted/
branch, becomes the new run's starting point, and that attempt's last
review feedback is folded into the opening prompt.

FLAGS
  -d, --detach        Start the continued run and return immediately; without it,
                      pressing d while the wait blocks detaches the same way.
  -cli, --cli <agent> Override the continued run's jailed agent. Without it
                      the run keeps the agent the original attempt ran with —
                      an unset original pins this config's agent, and the
                      pinned choice travels with the run, so later continues
                      inherit it instead of silently re-drifting with worker
                      restarts.

-p/--prefix does not apply: the continued run keeps the original run's
branch prefix.

EXAMPLE
  $ daedalus continue daedalus-42 "Retry, but split the migration in two"
`,
	"guide": `daedalus guide — send operator guidance to a running pipeline.

USAGE
  daedalus [-c config.yaml] guide <workflow-id> "<message>"

The message is folded into the agent's next fix prompt, steering a stuck
review loop without restarting the run.

EXAMPLE
  $ daedalus guide daedalus-42 "Focus on the database migration first"
`,
	"attach": `daedalus attach — reconnect to a pipeline and report its outcome.

USAGE
  daedalus [-c config.yaml] attach <workflow-id>

Reattach to a running (or already finished) pipeline, block until it
finishes, and report the outcome — the other half of "run -d". While
attached, pressing d detaches again without touching the run.
<workflow-id> is the identifier printed by "run" (also visible in
"temporal workflow list").

EXAMPLE
  $ daedalus attach daedalus-42
`,
	"list": `daedalus list — display past and current sessions on the task queue.

USAGE
  daedalus [-c config.yaml] list [max]

List past and current sessions (pipeline runs) on this task queue, newest
first: session id, status, last interaction datetime (close time once
closed, start time while running). Defaults to the 10 most recent; pass a
larger max to list more.

EXAMPLE
  $ daedalus list 25
`,
	"status": `daedalus status — is daedalus doing anything right now?

USAGE
  daedalus [-c config.yaml] status [-v|--verbose]

One command, a few lines, no side effects, scoped to the resolved config's
task queue (the queue ` + "`daedalus list`" + ` reports): how many runs are
active — running now, plus queued at their dependency gate (those using or
about to use tokens) — with the queued count broken out, and how many
workers are live on this host. No active runs and no live worker: a single
"idle" line. Parked, failed, and otherwise closed runs are not active and
never block it. Plain status is read-only — "daedalus worker status" is
the roster with the stuck-work recapture side effect.

FLAGS
  -v, --verbose   The overall picture: the task queue and config path, the
                  live worker count with per-worker name/state rows, the
                  active runs by id with their status stamps (queued ones
                  marked), sleeping runs (starved at the quota heartbeat,
                  waiting on a slot) as their own listing, and the managed-
                  key face — live key counts per wire, read from the host
                  relay's count-only /status (no unlock, no key material;
                  "no managed keys" when none; the relay being down
                  degrades that block alone, never the command).

EXAMPLES
  $ daedalus status
  runs: 3 active (1 queued)
  workers: 2 live

  $ daedalus status -v
  queue: daedalus  config: /home/me/deploy/config.yaml
  workers: 2 live
    deploy: running (pid 4124)
    second: not running
  runs: 3 active (1 queued)
    daedalus-42: running
    daedalus-43: pending (queued)
    daedalus-44: running
  sleeping: 1
    daedalus-41: starved
  keys: 3 live (anthropic: 3) — relay: 2 workers connected
`,
	"log": `daedalus log — show a session's captured task log.

USAGE
  daedalus log <workflow-id>
  daedalus log <workflow-id> --status
  daedalus log <workflow-id> -cot
  daedalus log <workflow-id>[/<run-id>] -cot
  daedalus log <workflow-id>[/<run-id>] -cot -cot-n <N>

Prints the task log ~/.local/state/daedalus/<workflow-id>.log: one block per jailed
agent or reviewer round — full stdout and stderr, untruncated — and one per
native test-suite execution. (Body lines that would look like a block
header are prefixed with one space, so output is preserved except for that
byte.) Each block header stamps the temporal run id
(first 8 characters), so a continued session's runs are distinguishable in
one file. Files untouched for 7 days are pruned along with the worker logs.
The plain dump ends with a tail block (--status needs none, it is itself
the brief; neither does -cot — it prints the bare CoT only, see below):

  === log tail: last log 2026-10-07T18:04:05Z — workflow daedalus-42 — <state> ===

naming when the last log material arrived (the task log file's last write)
and the run's state. Plain log derives the state from the task log alone:
a run with a round in flight reads "round in flight (stage=<role>): run
still going — this dump is not final"; otherwise it reads "run not running
(no round in flight per task log): this dump is final as far as the file
shows — completed vs crashed needs the temporal view (-cot)". The file
alone cannot tell a completed run from a crashed one, so the plain tail
never claims an outcome.

With --status, prints a short maintainer-facing brief instead: which agent
round is running right now (dev, dev-review, test, test-review, or idle),
when its transcript was last touched, and a one-line digest of the
transcript's latest entry — the "looks stuck" check. It is computed from
the task log, the worktree's persisted round-ownership record, and the
agent transcripts on disk alone, so it works even while the worker or
Temporal are down, and it is always scoped to the one workflow id given.
A missing log prints the same not-started error either way. Freshness is
attributed, never newest-wins: each round claims its ownership before
launch — its round id, run, agent, role, and start, persisted under
~/.daedalus/sessions — and while that claim is on record, only the
round's own material may date or digest the brief: the claimed session's
transcript (claude's transcript dir, pi's session dir, codex's rollout
tree), or, until a session id has correlated, the single unclaimed
transcript written since the round started. A round with no claim, no
correlated session, and no unambiguous window prints "last update:
unknown"; a claimed session whose transcript has not landed yet prints
"no transcripts yet" — with the claims on record, a concurrent run's or
a previous run's transcript cannot pose as this round's: claimed
sessions are excluded first, and a hit an uncorrelated same-agent
sibling could own drops out rather than be guessed at. The documented
exception is the lost-claim race: the record is one file written
unsynchronized, so two runs staging same-agent rounds in one worktree
can lose one claim — the loser's own faces still degrade to "unknown"
or the status line, but the survivor's guards see no sibling claim to
exclude and its brief can date and digest the claim-less sibling's
transcript until the survivor's own transcript lands and the window
turns ambiguous.
opencode keeps no transcript files: its freshness comes from one
"opencode session list" call against its session database, printed as the
claimed session's updated stamp with no digest — the messages stay in the
database. Aider keeps no addressable session state and shows
"last update: unknown" even while running; the task log itself is complete
for every agent.

With -cot, prints the last chain of thought the API outputted for the
addressed session instead of the task log: the bare CoT text — no
header, no section framing, no freshness footer. An execution that has
produced no CoT at all (a text-less turn, nothing yet) prints nothing
and exits 0; an in-flight one still in prefill shows the previous CoT,
per the in-flight state machine below. The argument addresses one
execution: a bare workflow id resolves its latest execution; <workflow-id>/<run-id>
pins one exactly — a full temporal run id, or a prefix matching exactly
one of the id's executions (an ambiguous or unknown prefix fails the
invocation). Two concurrent executions of one workflow id are legal,
and every face below is scoped to the addressed execution alone — a
sibling execution's rounds, captures, and transcripts can advance or
fill nothing.

-cot-n <N> (only with -cot) prints instead the addressed execution's
last N finished rounds' sections from Temporal history — whole sections
only, never truncated mid-section, oldest first; no live face and no
footer. Every section opens with a "====================================="
divider, and its header stamps the round's Temporal completion time
("=== round 2: dev-review (claude) @ 2026-10-05 14:32:11 UTC ==="), so
consecutive rounds read as separate blocks instead of one unbroken
blob. Rounds with a native thinking channel (claude, pi) show their
captured thinking; openai-wire rounds whose reasoning arrived inline in
the answer show the <think>-fenced part when the model fenced it
(tagless inline CoT cannot be told apart from the answer, so it is not
guessed at); rounds with no CoT at all (aider, opencode, codex) say so
per round. Needs the Temporal service up: it dials the resolved
config's host, or the default when no config is found. Reviewer rounds'
native thinking is not in history (the reviewer activity discards it at
capture), so review sections surface only fenced inline CoT. A retry of
a round appears as its own section — each attempt's CoT is its own.
Round numbers keep their place in the run's full history, so a tailed
view can open above round 1. 0 prints no completed sections; a negative
value is a usage error.

The bare -cot face follows one state machine. While a round is in
flight for the addressed execution, the face is that round's own
content: the relay serves the ongoing provider call's stream as it
decodes, so the face advances at token grain mid-call — no waiting for
the call to land. Until the round's own first material lands, the face
shows the previous CoT — the run-scoped newest capture, else the
history fallback — instead of blanking. The content comes from the
round's own sources, keyed to its persisted ownership claim: the
round-scoped relay capture (one per completed provider call), else the
claimed session's transcript — claude's and pi's transcript files render
continuously as the agent writes them; hands's mirrored stream file (its
stdout stream's last text or delivery prose, kept in the worktree's
.dh/sessions dir) advances per text event with no relay
involved; codex, opencode, and aider carry only the per-call capture leg
and stay on the previous CoT with the relay off until the round
completes. Attribution is the claim, never a newest-file guess — with
the claims on record, a transcript that cannot be tied to the round in
flight (another execution's session in the same worktree, an old run
with no claim) renders nothing of its own, and the lost-claim race
described above is the exception here too: in its sole-survivor gap the
claim-less sibling's transcript can render as the round in flight until
the survivor's own material lands. A round with neither a usable capture
nor an attributable transcript yet falls through to the previous CoT,
scoped to this execution — never another execution's material.

Between rounds — no round in flight — the face is the last content the
API outputted for the execution: the run-scoped newest relay capture,
else the last round's claimed transcript, else the newest CoT-bearing
finished round from the addressed execution's Temporal history (the
daemon-down or aged-out fallback). The captured response renders whole,
whatever its length; the relay's 1 MiB cap and its inline truncation
marker bound the captured prompt instead — the request side, which this
face never renders (it stays reachable through the capture record,
/capture).

-c/--config is rejected for every log mode: the raw log and --status read
the file by name alone, no config needed; -cot dials the resolved
config's host (or the default when none is found) without taking an
explicit path.

EXAMPLES
  $ daedalus log daedalus-42
  $ daedalus log daedalus-42 --status
  $ daedalus log daedalus-42 -cot
  $ daedalus log daedalus-42/1a2b3c4d -cot
  $ daedalus log daedalus-42 -cot -cot-n 3
`,
	"worker": `daedalus worker — manage the Temporal worker daemon.

USAGE
  daedalus [-c config.yaml] worker [start|stop|status|restart|wakeup <workflow-id>|report|foreground]
  daedalus worker restart <worker>            (from any directory)
  daedalus worker restart all | --all         (every worker on record)

ACTIONS
  start         (default) Run the worker as a detached daemon: logs append to
                ~/.local/state/daedalus/worker-<name>.log (pruned to the past
                week), the pid lives in
                ~/.local/state/daedalus/worker-<name>.pid — one daemon per
                worker name (the config's worker_id, else its task_queue).
  stop          Drain the daemon gracefully (SIGTERM).
  restart       Schedule a drain-restart: the config the restart is invoked with
                is re-read from disk and recorded, the running daemon is
                signalled, and the command returns immediately — the daemon
                drains its current tasks, then re-executes itself in place
                (same pid, same log) on the new config, so values changed
                since the worker was started (a rotated API key, a new model)
                take effect. A worker that is not running is simply started.
                --force (also -f after "worker restart") skips the drain: the
                old daemon is stopped and a replacement starts immediately,
                both pids reported, without blocking.
                Blast radius: a bare "worker restart" touches exactly the one
                worker it resolves to; "all"/--all signals every worker on
                record in the host-global record dir (~/.local/state/daedalus)
                regardless of the invoking directory. The drain restart keeps
                the old daemon serving until it has drained, then re-executes
                in place — only a failure at or after the re-exec takes it
                down; --force's replacement is a fresh start, so a failure
                after the old daemon was signaled (a relay dying mid-swap, a
                config deleted after it was loaded, a spawn or boot failure)
                leaves that worker down.
  status        List every worker on record — plus any live stray running without
                one, shown as "(no config record)" — with worker name, running
                pid, the binary version that worker is executing (so a daemon
                started before a CLI upgrade is visible as such; STALE-prefixed
                when the daemon's build commit differs from the CLI's own, with
                the build's commit and time) and its daemon start time, live
                API probe, config record, and log path. Also the
                recapture point: a running workflow whose outstanding activity
                attempt is held by a worker identity with no live poller (a
                worker that died mid-round) is recovered automatically — the
                stuck attempt is failed so the workflow reschedules it, and a
                worker is restarted (or started, from the queue's most recent
                config record) only when the attempt's queue has no live
                poller left. Each action prints a [DAEDALUS-ALERT] line here
                and to the worker log; with nothing stuck, status is a
                read-only no-op.
  foreground    Run attached to this terminal — the daemon child's mode, and the
                way to debug a worker that will not start.
  wakeup        Interrupt a RUNNING session's quota heartbeat so the round
                resumes immediately: "daedalus worker wakeup <workflow-id>".
                For when the provider recovered (or its fallback does) but
                the run is still sleeping out its hourly retry — the operator's
                alternative to waiting up to maxQuotaHeartbeats hours. No
                prompt is taken (that is "guide"/"continue"); the run keeps
                its id and worktree. The signal has two consumers — the
                quota heartbeat and the dependency gate's poll wait (a run
                pending on a dependency ends that wait immediately); a
                session sleeping in neither buffers the wakeup, skipping
                only its next wait. A closed (canceled/failed/parked) or
                unknown id is a usage error — closed sessions resume with
                "continue", and the id can be checked against "daedalus
                list". The workflow must belong to the active config's task
                queue: a mismatched -c fails without acting.
  report        Summarize AI provider usage (cost, tokens, time) captured in
                workflow history for this config's worker alone (its task
                queue — there is no -q/--all), and list this host's workers
                with their live slot occupancy and rounds waiting. Flags:
                --json, --table.

ARGUMENTS
  <action>              One of the actions above (default: start).
  restart <worker>      That one worker, from its recorded config, from any directory.
  restart all | --all   Every worker on record, each with its own recorded config —
                        host-global: every worker on record in
                        ~/.local/state/daedalus, whatever directory the command
                        runs from.

FLAGS
  -c, --config <path>   Path to the config file. Accepted by start, stop, bare
                        restart, foreground, wakeup, and report. Rejected by
                        status, restart <worker>, and restart all — those act
                        from the recorded configs alone, so -c would have no
                        effect.
  -t, --type <type>     Which pollers this daemon starts: dev (pipeline rounds
                        and reviews only — no test-queue poller) or test (test
                        suites and the repro gate only — no pipeline poller).
                        Omit for both pollers, the default. Accepted by start,
                        bare restart, and foreground. Rejected everywhere else:
                        status and the record-driven restarts act from the
                        recorded configs alone and revive the daemon untyped,
                        stop drains whatever daemon runs and wakeup interrupts
                        one session, and a run config is never persisted, so
                        pass -t again on a bare restart.
  --all                 Restart target: every worker on record (same as the
                        "all" argument).
  -f, --force           Immediate-swap restart: accepted after "worker restart"
                        only, in either spelling, where it stops the old
                        daemon and starts the replacement right away instead
                        of scheduling a drain. The drain restart keeps the old
                        daemon serving until it has drained, then re-executes
                        in place, so only a failure at or after the re-exec
                        takes it down; a forced replacement is a fresh start —
                        a failure after the old daemon was signaled (a relay
                        dying mid-swap, a config deleted after it was loaded,
                        a spawn or boot failure) leaves that worker down.
                        Anywhere else -f stays the global --file.

The untyped daemon (no -t) also serves the deployment's suite task queue —
the Temporal-wide shared "test" queue with shared_test_queue true (the
default), or its own derived "<task_queue>-test" otherwise — that executes
native test suites, bounded by config max_concurrent_tests. ("daedalus
report" shows the jailed-round slot occupancy, not the suite queue's.)

Landing canary: worker daemons serve the binary loaded at their start, so
after any pipeline-code landing, restart every configured queue's daemon
before the next run — "daedalus worker restart all" covers every worker on
record (each config's task queue and its derived suite queue), not only
the invoking config's — and run a canary run-health check on the fresh
build before real work rides it. A daemon still serving the old build
reads STALE in "worker status" (its build commit differs from the CLI's
own), next to its start time.

anthropic.key is optional — if unset, the jailed agent authenticates through
the worker's inherited environment or its own login.

For a local Temporal dev server matching the defaults: temporal server start-dev
`,
	"init": `daedalus init — generate a fully commented config-example.yaml.

USAGE
  daedalus init [prompt] [slim]
  daedalus init prompt <dir>

Bare init writes config-example.yaml in the current directory: the full
example, every field with its default value, fully commented. Copy it to
config.yaml and edit. Refuses to overwrite an existing file.

Profile arguments sample that example into a starting point for one
feature: the base configuration — everything outside a profile's blocks —
plus the requested slices, in file order. A profiled init regenerates the
file, overwriting any existing one; there is no merging with what an
earlier init wrote, so to hold two slices pass both profiles in one call
("daedalus init prompt slim", which is the full example):

  prompt   The prompt: block — project-wise prompt overrides, a directory
           of replacement prompts resolved and validated at worker startup.
   slim     The self-hosted-LLM slice for the aider/pi agents: the slim:
            block with slim.planner, slim.parser, and slim.final_review.
            The base always keeps agent, thinking, and
            max_concurrent_agent_runs, so the file stands alone.

"daedalus init prompt <dir>" — a second word naming no profile — scaffolds
the prompt-override directory <dir> instead: every prompt's current
embedded source as a ready-to-edit sample, plus the README guide (activation,
the startup-enforced writing rules, and each prompt's data fields). It then
writes the prompt-profile example as above. Refuses a non-empty target dir;
the scaffolded samples themselves override nothing until edited.

Configuration is read from the first of ./config.yaml,
./.daedalus/config.yaml, and ~/.config/daedalus/config.yaml (-c/--config
overrides the path); the last makes the CLI work from any directory. A
fresh "daedalus run <repo-path>" additionally prefers the target repo's
.daedalus/config.yaml over all of the above — an explicit -c/--config
still wins over it; see "daedalus run --help".

CONFIGURATION REFERENCE
  agent                 Jailed agent CLI: claude, opencode, pi, aider
                        (deprecated), or codex (default claude; run
                        -cli/--cli overrides per run). Launch gate: a run
                        whose agent cannot take the config's only serving
                        endpoint fails at launch (start and continue) —
                        claude needs an anthropic channel (url, or key
                        alone on the public base); codex/opencode/aider are
                        openai-only; pi is staged on the openai channel
                        only; an all-unset config never trips it
  thinking              Thinking toggle: an explicit false sends each
                        agent its own off lever (pi --thinking off, aider
                        --thinking-tokens 0, claude MAX_THINKING_TOKENS=0);
                        unset or true leaves every agent on its own default
                        (default true)
  stream                Streaming toggle: an explicit true/false sends
                        --stream/--no-stream on jailed aider rounds (the
                        only agent with a verified lever); absent leaves
                        every agent on its own streaming default
  branch_prefix         Prefix for preserved branches, <prefix>/issue-<id>-<ts>
                        (default daedalus; run -p/--prefix overrides per run)
  worker_id             Name the worker daemon is managed under: keys the
                        pid/log/config-record files and names the target of
                        "worker restart <id>" (default: the task queue)
  tests_timeout         Ceiling for one execution of the repo's native test
                        suite (default 30m)
  agent_run_timeout     Ceiling for one jailed-agent round (default 45m)
  cleanup_timeout       Ceiling for one worktree cleanup (default 30m)
  max_concurrent_agent_runs
                        Jailed-agent rounds this worker runs at once; further
                        rounds queue (default 2; slim.enabled: true forces 1)
  slim                  Slim mode section for small self-hosted models
                         (aider/pi): enabled: true gives one jailed-agent
                         round at a time (no two provider requests in
                         flight) and aider's weak/editor models pinned to
                         AIDER_MODEL under DAEDALUS_SLIM; slim.parser, when
                         set, starts the worker's loopback tool-call relay,
                         which lifts text-encoded tool calls into the native
                         wire pi executes (the parser model is resolved
                         against slim.parser.url falling back to the
                         provider's serving url); the per-model
                         limits stay operator-side — see config-example.yaml
                         for the per-agent prerequisites
  mid                   Mid-tier mode for capable remote models on the
                        deployment's own provider channel (either wire):
                        requires verdict_repair (marker-less review
                        verdicts route through the /v1/systemone decision
                        contract), adds no endpoint fields, wire
                        restriction, clamp, or flow reroute, and is
                        mutually exclusive with slim.enabled (flagship
                        stays the default with neither set)
  max_concurrent_tests  Native test suites the test worker (the
                        deployment's suite queue) runs at once; further
                        suites queue (default 2)
  shared_test_queue     true (default) schedules this deployment's native
                        test suites on the Temporal-wide shared "test"
                        queue, served by every deployment's workers. false
                        moves them to this deployment's own derived
                        "<task_queue>-test" queue, schedulable only by its
                        own workers — flip it and upgrade this
                        deployment's daemons in the same pass.
  priority              This deployment's consumer priority in the host's
                        managed key pool (only consulted when a serving
                        section sets managed_key): 1 highest, 3 the
                        default; out of range fails the load. It orders
                        the waits — a saturated key's hold queue and the
                        revival that wakes provider-starved runs as a
                        dried key comes back — never the routing: a
                        lower priority waits longer at the same key, it
                        is not served by a different one.
  metrics               Host metrics participation: on unless the config
                        opts out (enabled: false). The worker's start is
                        gated on the host metrics daemon ("daedalus
                        dash start"), every provider round is staged
                        through its loopback relay, and per-round token
                        usage lands in its ledger. port (default 7777) is
                        the daemon's dashboard listener (LAN-wide, no
                        auth); relay_port (default 7778) the loopback
                        relay. The daemon is host-global — one per
                        machine, its ports taken from the config it was
                        started with. The managed key pool (managed_key)
                        lives here: its enrolled keys rest encrypted in
                        the shared metrics database under a master
                        keyfile beside it — the db file alone reads as
                        noise, but a backup of the pair (db + keyfile)
                        contains live key material — treat it like the
                        keys themselves
  bug_filing            Out-of-scope-bug filing toggle. Off by default (the
                        section absent, or enabled: false): no bug files are
                        written and out-of-scope bugs surface in round
                        replies and review comments only. When enabled, the
                        round prompts instruct the agent to file every
                        out-of-scope bug as a file under bug_filing.dir —
                        worktree-relative, resolved against the run's
                        worktree root; dir empty keeps the historical
                        backlog/bugs path. Without bug_filing.mirror the
                        files are committed branch content like any other
                        diff. With a mirror set (absolute, or ~/… — a
                        relative path, the filesystem root, or a colon is
                        rejected at load) the host dir is bind-mounted
                        read-write into each jailed round's sandbox at dir,
                        so the agent's writes land on the host directly and
                        never ride the branch. A configured mirror hands
                        the jailed agent a read-write window onto a host
                        path — repo content could steer writes under it —
                        so point it at a dedicated directory. While
                        enabled, load also rejects an absolute dir, one
                        escaping the worktree root, or one with empty or
                        dot path components; and while a mirror is
                        configured, a colon in dir (it is composed into the
                        jail's mount spec). Any other bytes render verbatim
                        into the round prompts
  test_output           Suite-output dump shape. Dumping is unconditional:
                        the native test suite execution each round writes
                        its complete combined output to
                        <test_output.dir>/<timestamp>.log in the run's
                        worktree and the run's tester, reviewer, and result
                        report are told the path — the fix loop can then
                        read the full record inside its sandbox instead of
                        a transport-bounded excerpt (the record must stay
                        readable inside the sandbox, or triage starves).
                        Off by default (the section absent, or enabled:
                        false), <test_output.dir> is the default
                        .daedalus/test-output path and nothing mirrors; the
                        section shapes the dumping, it does not switch it
                        off. When enabled, a configured dir applies and
                        mirroring goes live. The dir is kept out of
                        "git status" via .git/info/exclude, so the dump
                        never joins the deliverable diff; the run's
                        worktree cleanup removes it. dir empty keeps the
                        default .daedalus/test-output path. Same path
                        validation as bug_filing while enabled
  temporal.host         Temporal frontend address (default 127.0.0.1:7233)
  temporal.ui_port      Temporal UI port, shown at worker startup (default 8233)
  temporal.task_queue   Routing key; distinct projects or flows sharing one
                        Temporal server use distinct queues (default
                        daedalus). Rejected when it is the reserved name
                        "test" or carries the "-test" suffix — suite
                        queues derive from it (shared_test_queue) and must
                        never collide with a main queue.
  provider              Wire-agnostic primary provider (the preferred
                        section): type (required — anthropic or openai;
                        missing or unknown is a load error) selects the wire
                        format and the env channel the values export on, so
                        one section fully serves a model: url/key/model and
                        timeout_ms on both wires, the sizing pair on both
                        (it rides the wire-agnostic exports), heartbeat_model
                        on anthropic only, and the sampler knobs on openai
                        only — a knob on the wire without a consumer is a
                        load error, never inert. heartbeat (both types)
                        names the "worker status" probe's wire shape.
                        Per-field precedence (role
                        overrides > provider > legacy): a field the provider
                         section sets wins; an unset one leaves the legacy
                         value; provider: is the only source — there are no
                         legacy anthropic:/openai: sections.
  provider.managed_key  Enroll this wire in the host's managed key pool
                          (the metrics daemon juggles a set of enrolled keys
                          instead of this section's own): "" off (default),
                          "pool" rides the pool's assignments — any other
                          value is a load error (the pinned-alias mode is
                          retired; a single-key deployment puts its url/key
                          straight in the provider section). A managed section
                          carries no key or url of its own (the pool entries
                          own both — setting them together is a load error),
                          and the pool needs the metrics relay enabled (also a
                          load error).
                        top-level priority orders this deployment's waits;
                        per-entry quota fields (provider, refresh window
                        and time) are set per entry on the dash's keys
                        screen — picking a provider (z.ai plan quota,
                        openrouter key credits, claude or openai
                        subscription) turns quota management on and derives
                        the subscription flag — not in this config
  provider.heartbeat    Which request "worker status" spends to learn the
                        backend is alive — a property of the backend behind
                        url, not of the wire rounds speak: openai (GET
                        {url}/models, no token spent), anthropic (POST
                        count_tokens — validates the key, bills nothing),
                        ollama (GET /api/ps at the server root; the /v1
                        suffix the url carries is trimmed), colibri (GET
                        /status — alive-and-serving vs serving-wedged),
                        omlx (POST /tokenize), or gen-heartbeat (the real
                        minimal generation — costs tokens, holds a serving
                        slot, parses the 429 quota-reset stamp). Unset,
                        the probe picks the non-token check matching the
                        wire it dials: count_tokens on anthropic, the
                        model list on openai. The default changed: every
                        config probed gen-heartbeat before this field
                        existed, so hosted-wire configs (z.ai) wanting
                        the old completion proof set gen-heartbeat. The
                        field lives on the provider: and fallback:
                        sections — a legacy-only config reaches it by
                        adding a minimal provider: section naming just
                        type and heartbeat (its unset url/key/model fall
                        through to the legacy sections)
  fallback.enabled/url/key/model/heartbeat_model
                        Independent secondary provider: when a jailed round
                        fails with the primary's quota exhausted, the worker
                        retries it on the fallback and keeps using it until
                        the primary recovers (reset stamp parsed when the
                        provider emits one, else 20m/40m/60m holds, 5h cap)
  fallback.type         Fallback wire style: anthropic (default) or openai;
                        governs the status probe and failover env. A round's
                        wire is chosen by the agent (claude dials ANTHROPIC_*),
                        so openai serves only agents dialing OPENAI_BASE_URL;
                        pi and aider dial whichever provider their selected
                        model uses, and codex dials OpenAI wire formats only,
                        so an openai fallback is exactly what serves it
  fallback.heartbeat    The fallback probe's format — same values as
                        provider.heartbeat; probed only when the main probe
                        misses and a fallback is armed
`,
	"config": `daedalus config — print the active configuration.

USAGE
  daedalus [-c config.yaml] config

Prints which config file this invocation resolved to — the first of
./config.yaml, ./.daedalus/config.yaml, and ~/.config/daedalus/config.yaml
that exists (an explicit -c/--config wins; named in the "# config:" first
output line, since with three possible sources "the current config" is
ambiguous without it) — followed by every config field as YAML.

The output is the file's own view, not the effective one: fields set in the
file print exactly as written, fields absent from it print empty. Empty
means "the documented default applies", not "off" — the defaults are listed
in the reference table of "daedalus init --help". Durations print as
duration strings ("30m0s"), plain 0 when unset.

Keys print verbatim, unredacted: the command shows the operator their own
file in their own terminal — the same values cat on it would.

A config daedalus cannot load (unknown agent, reserved task queue, negative
timeout, enabled fallback missing url/key/model, an invalid provider
section, bad branch prefix or worker id) fails with the usual "load
config:" diagnostic — that error is itself the answer to why the current
config is not a working one.

EXAMPLE
  $ daedalus config
`,
	"dash":    dashHelp,
	"metrics": dashHelp,
	"wipe": `daedalus wipe — erase a session's work on disk entirely.

USAGE
  daedalus [-c config.yaml] wipe <workflow-id> [--yes]

Stops the session if it is still executing (cancel + wait for its cleanup
to close the workflow), then permanently deletes everything daedalus put
on disk for it: the worktree under
~/.daedalus/worktrees/<task-queue>/<segment> (uncommitted changes die
with it), the session's in-flight feat/<segment>-* branches (stale ones
from crashed runs included), every preserved
<branch-prefix>/<segment>-* deliverable branch, the aborted/<segment>
continue-snapshot branch, the per-worktree session-state file under
~/.daedalus/sessions/, and the task log
~/.local/state/daedalus/<workflow-id>.log.
<segment> is "issue-<id>", prefixed "<flow>-" for any flow other than
feature-dev; the interactive confirmation prints the real derived paths
before asking.

After a successful wipe, Temporal's workflow history is the only record
that the session ever happened: "continue" on the wiped id reports
"nothing to continue" (the aborted/ snapshot it builds on is gone), and
"log" reports the task log missing. "attach" still finds the run — it
reads Temporal alone — and reports the run's recorded outcome.

The session must belong to the active config's task queue: a mismatched -c
fails without acting. An unknown id is a usage error (check "daedalus
list"). Artifacts are erased best-effort — each is reported as removed /
already absent / failed, and the exit is non-zero when anything failed.

Agent transcripts (claude's ~/.claude/projects/<slug>/, pi's
~/.pi/agent/sessions/...) are deliberately left in place: they are
host-side agent state, not run deliverables, and the task log already
carries the rounds' full output.

FLAGS
  --yes   Skip the interactive confirmation (scripted use). Without it,
          wipe prints everything it is about to erase — with an explicit
          warning when the target is parked, whose preserved work is what
          "continue" would resume — and requires typing "yes"; a bare
          invocation never wipes. Wiping parked sessions is allowed: that
          is the point.

EXAMPLE
  $ daedalus wipe daedalus-42
`,
	"version": `daedalus version — print the CLI version.

USAGE
  daedalus version | daedalus -v | daedalus --version
`,
	"completion": `daedalus completion — print a shell tab-completion script.

USAGE
  daedalus completion bash|zsh

Prints the tab-completion installer for the named shell. The whole install
is one eval in a shell rc (daedalus writes no files):

  eval "$(daedalus completion bash)"     # in .bashrc
  eval "$(daedalus completion zsh)"      # in .zshrc

On every tab press the script asks the hidden "daedalus __complete" probe
what can come next — commands, worker actions, worker restart targets,
live workflow ids (one bounded Temporal query per tab press; a dead
Temporal answers empty), init's profiles, completion's shells, and
flags — and falls back to the shell's own file completion when the probe
answers nothing (which serves -f/--file values and paths). The candidate
logic lives in the binary the script calls, so an installed script
self-updates with it: a command or flag added to daedalus is completed
without reinstalling anything.
`,
}

// workerActionHelp holds the per-subaction help screens behind
// "daedalus worker <action> --help": each action's arguments plus the
// flags it accepts and the ones it rejects — the per-action slice of the
// FLAGS section in "daedalus worker --help". The dispatch (main.go) answers
// before config resolution, like every help path; an action missing here
// fails right there with the same "unknown worker action" diagnostic, so a
// misspelled probe never dies at the config lookup either.
var workerActionHelp = map[string]string{
	"start": `daedalus worker start — run the worker as a detached daemon (the
default worker action).

USAGE
  daedalus [-c config.yaml] worker start [-t dev|test]

Logs append to ~/.local/state/daedalus/worker-<name>.log (pruned to the
past week), the pid lives in ~/.local/state/daedalus/worker-<name>.pid —
one daemon per worker
name (the config's worker_id, else its task_queue). The daemon re-executes
"worker foreground" with the resolved config path, so it keeps serving if
the invoking directory goes away.

FLAGS
  -c, --config <path>   Path to the config file the daemon runs with; its
                        absolute path is recorded, so a later
                        "worker restart <name>" revives it from anywhere.
  -t, --type <type>     Which pollers this daemon starts: dev (pipeline
                        rounds and reviews only — no test-queue poller) or
                        test (test suites and the repro gate only — no
                        pipeline poller). Omit for both pollers, the
                        default. The type is a run config, never recorded:
                        a later bare "worker restart" comes back untyped
                        unless -t is passed again.

"daedalus worker --help" has the full worker reference (every action, the
suite task queue, and the "worker status" recapture behavior).
`,
	"stop": `daedalus worker stop — drain the daemon gracefully (SIGTERM), then
clear its pid file.

USAGE
  daedalus [-c config.yaml] worker stop

The worker addressed is the invoking config's (worker_id, else its
task_queue). An already-stopped worker prints "worker not running",
clears a stale pid file, and exits 0.

FLAGS
  -c, --config <path>   Path to the config file naming the worker.

-t/--type is rejected here: it shapes only start, bare restart, and
foreground — a stop drains whichever daemon is running.

"daedalus worker --help" has the full worker reference.
`,
	"status": `daedalus worker status — list every worker on record, plus any live
stray running without one, shown as "(no config record)".

USAGE
  daedalus worker status

Prints, per worker: name, running pid, the binary version that worker is
executing (so a daemon started before a CLI upgrade is visible as such) —
with the build's VCS commit and time when stamped, and STALE-prefixed when
the daemon's build commit differs from the CLI's own — the daemon start
time next to that build stamp, so a stale daemon is visible without
archaeology, live API probe, config record, code path (the repo path of
each run currently executing on the worker's queue, or an idle display
value), and log path. Also the recapture point: a
running workflow whose outstanding activity attempt is held by a worker
identity with no live poller (a worker that died mid-round) is recovered —
the stuck attempt is failed so the workflow reschedules it, and a worker
is restarted (or started, from the queue's most recent config record) only
when the attempt's queue has no live poller left; each action prints a
[DAEDALUS-ALERT] line here and to the worker log. With nothing stuck,
status is a read-only no-op.

FLAGS
  none. status acts from the recorded per-worker configs alone, from any
  directory: -c/--config and -t/--type are both rejected — they would have
  no effect on a listing driven by the records.

"daedalus worker --help" has the full worker reference.
`,
	"restart": `daedalus worker restart — move a worker onto the config re-read
from disk, so values changed since the worker was started (a rotated API
key, a new model) take effect.

USAGE
  daedalus [-c config.yaml] worker restart [-t dev|test]   (bare: this config's worker)
  daedalus worker restart <worker>                         (from any directory)
  daedalus worker restart all | --all                      (every worker on record)

The default restart is scheduled, not blocking: the new config is written
to the worker's record, the running daemon is signalled, and the command
returns immediately — "restart scheduled (drains current tasks)". The
daemon drains its current tasks, then re-executes itself in place (same
pid, same log) on the recorded config and worker type. A worker that is
not running is simply started, as before.

FLAGS
  -c, --config <path>   Bare form only: the config the restart runs with
                        (the re-execution rewrites the worker's record
                        with it). Rejected by "restart <worker>" and
                        "restart all" — those act from the recorded
                        configs alone.
  -t, --type <type>     Bare form only: dev, test, or omitted for both
                        pollers. Rejected by the record-driven forms — a
                        run config is never persisted, so they re-execute
                        untyped; pass -t again on a bare restart to keep
                        a typed daemon.
  --all                 Restart-target spelling of the "all" argument.
  -f, --force           Skip the drain: SIGTERM the old daemon and start
                        the replacement immediately — old and new pids
                        reported, never blocking (the old daemon's own
                        drain is its own). Accepted after "worker restart"
                        only, in either spelling; anywhere else -f is the
                        global --file.

"daedalus worker --help" has the full worker reference.
`,
	"foreground": `daedalus worker foreground — run the worker attached to this
terminal: the daemon child's mode, and the way to debug a worker that will
not start.

USAGE
  daedalus [-c config.yaml] worker foreground [-t dev|test]

Runs in the foreground until interrupted. Prompt overrides resolve and
validate here, so a bad one fails the start before any poller registers.

FLAGS
  -c, --config <path>   Path to the config file.
  -t, --type <type>     Which pollers to start: dev or test; omit for
                        both pollers, the default.

"daedalus worker --help" has the full worker reference.
`,
	"wakeup": `daedalus worker wakeup — interrupt a RUNNING session's quota
heartbeat so the round resumes immediately.

USAGE
  daedalus [-c config.yaml] worker wakeup <workflow-id>

For when the provider recovered (or its fallback does) but the run is
still sleeping out its hourly retry — the operator's alternative to
waiting up to maxQuotaHeartbeats hours. No prompt is taken (that is
"guide"/"continue"); the run keeps its id and worktree. The signal has
two consumers — the quota heartbeat and the dependency gate's poll wait
(a run pending on a dependency ends that wait immediately); a session
sleeping in neither buffers the wakeup, skipping only its next wait. A
closed (canceled/failed/parked) or unknown id is a usage error — closed
sessions resume with "continue", and the id can be checked against
"daedalus list". The workflow must belong to the active config's task
queue: a mismatched -c fails without acting.

FLAGS
  -c, --config <path>   Path to the config file (names the owning task
                        queue and the Temporal host).

-t/--type is rejected here: it shapes only start, bare restart, and
foreground.

"daedalus worker --help" has the full worker reference.
`,
	"report": `daedalus worker report — summarize AI provider usage and worker slots for
this config's worker.

USAGE
  daedalus [-c config.yaml] worker report [--json|--table]

Aggregates the raw per-round provider metrics captured in workflow history
(cost, tokens in/out, cache tokens, duration — stamped per round by the
jailed agent CLIs that report them) into per-session, per-day, per-worker,
and total slices, and lists this host's workers with their live slot
occupancy (busy/total) and rounds queued waiting for a slot. Scoped to the
invoking config's worker — its task queue — alone; there is no -q/--all.

CLIs without a structured result (opencode, codex, aider) report only the
worker's measured wall time: their rounds count toward ROUNDS and TIME with
zero cost and tokens. pi's --mode json events carry usage, so its rounds
report cost and tokens like claude's. Rounds that ran before
usage capture carry no Usage at all in history and are absent from the
slices entirely, not zeroed.

FLAGS
  --json    Emit the whole report as JSON instead of a table.
  --table   Table output (the default; accepted for explicitness).

"daedalus worker --help" has the full worker reference.
`,
}
