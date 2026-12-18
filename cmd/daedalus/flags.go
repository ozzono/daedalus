package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"go.temporal.io/sdk/client"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/runstart"
)

// defaultConfigPath is used when -c/--config is not given: looked up in the
// working directory, then in the working directory's .daedalus/, then in the
// user-level home (see resolveConfigPath).
const defaultConfigPath = "config.yaml"

// homeConfigDir is the config's user-level home, ~/.config/daedalus. A
// config there is found from any directory, so worker and client commands
// work wherever they are invoked.
const homeConfigDir = ".config/daedalus"

// defaultWorkflowName is used when -w/--workflow is not given — the
// runstart seam's own constant, so the ID scoping and slim reroute can
// never drift from the workflow-ID derivation in runstart.Start.
const defaultWorkflowName = runstart.DefaultWorkflow

// workflowRegistry maps the names accepted by -w/--workflow to their
// flows. The registry is shared with the dashboard's form submit — both
// paths validate against this one map (internal/runstart), so a flow
// added there is selectable from the CLI and the UI alike with no second
// list to drift.
var workflowRegistry = runstart.Registry

// Worker-type values for -t/--type on the worker command: a run config
// choosing which pollers one daemon process starts. Absence (the empty
// string) means both pollers — there is deliberately no "all" spelling.
const (
	workerTypeDev  = "dev"
	workerTypeTest = "test"
)

// flags holds the global options extractable from anywhere in the argument
// list.
type flags struct {
	configPath string
	// configSet reports that -c/--config appeared on the command line, so
	// an explicit (but ignored) -c can be told apart from the default.
	configSet bool
	workflow  string
	// workflowSet reports that -w/--workflow appeared on the command line:
	// the config gate on the slim flow applies only to a defaulted -w, an
	// explicit one always wins (see the run path in main.go).
	workflowSet bool
	taskFile    string
	detach      bool
	// branchPrefix, set via -p/--prefix on `run`, overrides the config's
	// branch_prefix for that run's preserved branch.
	branchPrefix string
	// appendID, set via -a/--append on `run`, targets an already-running
	// pipeline instead of starting a new one.
	appendID string
	// agentCLI, set via -cli/--cli on `run`, overrides the config's agent
	// for that run: the selection travels with the run's workflow input, so
	// it applies on whichever worker serves the queue.
	agentCLI string
	// folders, set via -folder/--folder on `run` (repeatable), grants the
	// run read-write access to host folders: each path travels with the
	// run's workflow input and is mounted into the jailed rounds' sandbox.
	folders []string
	// depends, set via -dep/--depends on `run`, chains the fresh run
	// behind another workflow: the id travels with the run's workflow
	// input and the gate inside it blocks until the dependency resolves.
	depends string
	// taskPath, set via -task/--task on `run`, records the task file the
	// run works from: the path travels with the run's workflow input and
	// stamps the DaedalusTaskFile visibility attribute, so an operator can
	// query which task doc a run came from. Pure metadata — unlike -f it
	// never replaces the prompt and carries no folder-grant semantics.
	taskPath string
	// skipPreflight, set via --skip-preflight on `run`, tells the run's
	// preflight gate to open on a red baseline instead of parking: the
	// suite still runs and the red result stays on record, but the run
	// proceeds — a red baseline is the submitter's stated premise, and
	// the flow's own suite gating is the expected route for the fix.
	skipPreflight bool
	// depForce, set via -dep-force/--dep-force on `run` alongside
	// -dep/--depends, releases this single chain past a dependency that
	// already stopped without approval — parked, failed, timed out,
	// canceled, terminated — whatever the config's skip flags say. A vanished
	// dependency id still refuses: that is a broken submit, not a state
	// to move past.
	depForce bool
	// status, set via --status on `log`, prints the task's status brief
	// instead of the raw log.
	status bool
	// cot, set via -cot on `log`, prints the run's chain-of-thought logs
	// from Temporal history instead of the raw log.
	cot bool
	// cotN, set via -cot-n <N> on `log` alongside -cot, limits the CoT
	// view to the last N completed rounds. -1 (the zero shape parseFlags
	// starts from) means the flag never appeared: every round prints.
	cotN int
	// workerType, set via -t/--type on the worker command, shapes that
	// daemon process's pollers: a run config, not recorded anywhere —
	// restarts of the same worker come back untyped (both pollers).
	workerType string
	// yes, set via --yes on `wipe`, skips the interactive confirmation for
	// the destructive erase (scripted use).
	yes bool
	// force, set via -f/--force on `worker restart`, swaps a live daemon
	// immediately instead of scheduling its drain-and-re-exec (and skips
	// workerStart's live-pid refusal). Only the restart scope parses it:
	// there -f re-scopes from run's --file to force; everywhere else -f
	// keeps its global meaning and --force is unknown.
	force bool
	// rotateKeys, set via --rotate-keys on `dash`, orders the daemon's
	// managed key pool by ascending time to each key's declared quota
	// boundary — use-it-or-lose-it draining toward the refresh (the
	// metricsrelay rotateKeys posture) — instead of the tier/LRU ladder.
	// A daemon-boot flag like --no-auth's scope: the detached child
	// re-parses it from its spawn argv (metricsStart's childFlags), and
	// record-driven dash actions and every other subcommand reject it.
	rotateKeys bool
	// verbose, set via -v/--verbose on `status`, renders the detailed
	// face: the context line, per-worker rows, the runs by id, the
	// sleeping runs, and the keys block. Position-0 -v stays the version
	// flag (see the parse rule below).
	verbose bool
}

// flagSpec is one command-line flag: its semantic name (value-taking flags
// switch on it in set below, booleans map to their field directly) and
// whether it takes a value. The optional candidates source is the
// completion probe's candidates for the flag's value position
// (completion.go) — it takes the config path typed so far, since the
// candidates (workflow ids) depend on which config's queue is addressed;
// nil means the probe answers nothing there and the shell's file
// completion serves the value.
type flagSpec struct {
	name       string
	value      bool
	candidates func(configPath string) []string
}

// flagTable maps every accepted flag spelling to its spec — the single
// source read by both parseFlags and the shell completion's candidates
// (completion.go), so a flag added once is parsed and completed. Long
// spellings also accept the "--name=" value form.
var flagTable = map[string]flagSpec{
	"-c":               {name: "config", value: true},
	"--config":         {name: "config", value: true},
	"-w":               {name: "workflow", value: true},
	"--workflow":       {name: "workflow", value: true},
	"-f":               {name: "file", value: true},
	"--file":           {name: "file", value: true},
	"-a":               {name: "append", value: true, candidates: liveWorkflowIDs},
	"--append":         {name: "append", value: true, candidates: liveWorkflowIDs},
	"-p":               {name: "prefix", value: true},
	"--prefix":         {name: "prefix", value: true},
	"-cli":             {name: "cli", value: true},
	"--cli":            {name: "cli", value: true},
	"-folder":          {name: "folder", value: true},
	"--folder":         {name: "folder", value: true},
	"-dep":             {name: "depends", value: true, candidates: liveWorkflowIDs},
	"--depends":        {name: "depends", value: true, candidates: liveWorkflowIDs},
	"-task":            {name: "task", value: true},
	"--task":           {name: "task", value: true},
	"-t":               {name: "type", value: true},
	"--type":           {name: "type", value: true},
	"-d":               {name: "detach"},
	"--detach":         {name: "detach"},
	"--skip-preflight": {name: "skip-preflight"},
	"-dep-force":       {name: "dep-force"},
	"--dep-force":      {name: "dep-force"},
	"--yes":            {name: "yes"},
	"--status":         {name: "status"},
	"-cot":             {name: "cot"},
	"--cot":            {name: "cot"},
	"-cot-n":           {name: "cot-n", value: true},
	"--cot-n":          {name: "cot-n", value: true},
	"--rotate-keys":    {name: "rotate-keys"},
	"-v":               {name: "verbose"},
	"--verbose":        {name: "verbose"},
}

// parseFlags extracts -c/--config and -w/--workflow (which may appear
// anywhere) from args and returns them plus the remaining subcommand
// arguments.
func parseFlags(args []string) (f flags, rest []string, err error) {
	f = flags{configPath: defaultConfigPath, workflow: defaultWorkflowName, cotN: -1}
	set := func(name, value string) error {
		switch name {
		case "config":
			f.configPath = value
			f.configSet = true
		case "file":
			f.taskFile = value
		case "append":
			f.appendID = value
		case "workflow":
			if _, ok := workflowRegistry[value]; !ok {
				return fmt.Errorf("unknown workflow %q (available: %s)", value, workflowNames())
			}
			f.workflow = value
			f.workflowSet = true
		case "prefix":
			if err := config.ValidateBranchPrefix(value); err != nil {
				return err
			}
			f.branchPrefix = value
		case "cli":
			if err := config.ValidateAgent(value); err != nil {
				return err
			}
			f.agentCLI = value
		case "folder":
			f.folders = append(f.folders, value)
		case "depends":
			f.depends = value
		case "task":
			f.taskPath = value
		case "type":
			if value != workerTypeDev && value != workerTypeTest {
				return fmt.Errorf("unknown worker type %q (valid: %s, %s)", value, workerTypeDev, workerTypeTest)
			}
			f.workerType = value
		case "cot-n":
			n, err := strconv.Atoi(value)
			if err != nil || n < 0 {
				return fmt.Errorf("-cot-n wants a non-negative round count, got %q", value)
			}
			f.cotN = n
		}
		return nil
	}
	// The restart force scope: -f/--force mean force only after the
	// `worker restart` prefix (see restartForceFrom).
	forceFrom := restartForceFrom(args)
parse:
	for i := 0; i < len(args); i++ {
		a := args[i]
		// A `-v` ahead of every positional word is the version flag, not
		// verbose: the version short-circuit matches args[0] (main.go's
		// dispatch), so it must reach the dispatch as a positional word —
		// `daedalus -v` keeps printing the version, and `daedalus -c x -v`
		// does too. After a command word, -v re-scopes to verbose through
		// the table like any boolean flag.
		if a == "-v" && len(rest) == 0 {
			rest = append(rest, a)
			continue
		}
		// "--" ends flag parsing: everything after it is positional, so a
		// prompt that happens to start with -c or --workflow= survives.
		if a == "--" {
			rest = append(rest, args[i+1:]...)
			break parse
		}
		// Every accepted spelling is in flagTable: an exact match first,
		// then the "--name=" value form of a long value flag. Anything
		// else is positional — except the restart scope's force pair,
		// which overrides the table only after the `worker restart`
		// prefix (--force lives outside flagTable entirely, so it never
		// surfaces as a global flag candidate, and -f's global spelling
		// is --file, which the scope re-scopes to force in both
		// spellings).
		spec, known := flagTable[a]
		if i >= forceFrom && (a == "-f" || a == "--force") {
			spec, known = flagSpec{name: "force"}, true
		}
		hasEq, eqValue := false, ""
		if !known && strings.HasPrefix(a, "--") {
			if eq := strings.IndexByte(a, '='); eq > 0 {
				if s, ok := flagTable[a[:eq]]; ok && s.value {
					spec, known = s, true
					hasEq, eqValue = true, a[eq+1:]
				}
			}
		}
		if !known {
			rest = append(rest, a)
			continue
		}
		if spec.value {
			value := eqValue
			if !hasEq {
				if i+1 >= len(args) {
					return f, nil, fmt.Errorf("%s requires a value", a)
				}
				i++
				value = args[i]
			}
			if err := set(spec.name, value); err != nil {
				return f, nil, err
			}
			continue
		}
		switch spec.name {
		case "detach":
			f.detach = true
		case "skip-preflight":
			f.skipPreflight = true
		case "dep-force":
			f.depForce = true
		case "yes":
			f.yes = true
		case "force":
			f.force = true
		case "status":
			f.status = true
		case "cot":
			f.cot = true
		case "rotate-keys":
			f.rotateKeys = true
		case "verbose":
			f.verbose = true
		}
	}
	// -p/--prefix only means anything on a fresh `run`; reject it elsewhere —
	// append mode included — instead of accepting (and validating) an option
	// the subcommand ignores.
	if f.branchPrefix != "" && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("-p/--prefix only applies to run")
	}
	// Likewise -cli/--cli: the agent selection travels with a run's
	// workflow input. A fresh `run` sets it; a `continue` may override the
	// agent inherited from the original run (the inheritance below);
	// append mode still refuses — a pipeline being steered has its agent
	// already fixed.
	if f.agentCLI != "" && len(rest) > 0 && ((rest[0] != "run" && rest[0] != "continue") || f.appendID != "") {
		return f, nil, errors.New("-cli/--cli only applies to run and continue")
	}
	// Likewise -folder/--folder: the grants travel with a run's workflow
	// input, so only a fresh `run` can honor them — append mode steers a
	// pipeline whose trust surface (grants included) is already fixed.
	if len(f.folders) > 0 && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("-folder/--folder only applies to a fresh run")
	}
	// Likewise -dep/--depends: the chain is decided at submit (the
	// dependency preflight runs once, at start), so only a fresh `run`
	// can carry one — append mode steers a pipeline whose dependency was
	// already resolved or never existed.
	if f.depends != "" && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("-dep/--depends only applies to a fresh run")
	}
	// Likewise -task/--task: the task-file record travels with a fresh
	// run's workflow input (DaedalusTaskFile visibility), so only a fresh
	// `run` can carry one — append mode steers a pipeline whose task doc
	// is already fixed, and `continue` inherits the original run's record.
	if f.taskPath != "" && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("-task/--task only applies to a fresh run")
	}
	// Likewise -w/--workflow: the flow is decided at start and travels in
	// the run's workflow input, so only a fresh `run` can honor it —
	// append mode steers a pipeline whose flow is already fixed, and a
	// session `continue` resumes keeps the flow it started with.
	if f.workflowSet && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("-w/--workflow only applies to a fresh run")
	}
	// Likewise -f/--file: the task description is read only by the run
	// dispatch — a fresh run's "<prompt>" replacement and append mode's
	// folded-in prompt — so any other command would parse the pattern (or
	// glob) and drop it without a word.
	if f.taskFile != "" && len(rest) > 0 && rest[0] != "run" {
		return f, nil, errors.New("-f/--file only applies to run")
	}
	// Likewise -a/--append: targeting an already-running pipeline is the
	// run dispatch's append mode alone — guide addresses a pipeline by
	// positional id, and no other command takes one.
	if f.appendID != "" && len(rest) > 0 && rest[0] != "run" {
		return f, nil, errors.New("-a/--append only applies to run")
	}
	// And -d/--detach: it shapes the invoking process's own wait — a fresh
	// run's block-until-finish and a continue's. Append mode returns after
	// folding its prompt in regardless; attach is the reconnect half of
	// `run -d` — blocking is its whole purpose, so -d has nothing to shape
	// there — and no other command blocks on a pipeline at all.
	if f.detach && len(rest) > 0 && ((rest[0] != "run" && rest[0] != "continue") || f.appendID != "") {
		return f, nil, errors.New("-d/--detach only applies to a fresh run and continue")
	}
	// Likewise --skip-preflight: the gate decision is made once, at the
	// fresh run's start (the workflow input carries it), so only a fresh
	// `run` can carry it — append mode steers a pipeline whose baseline
	// was validated or skipped before it existed.
	if f.skipPreflight && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("--skip-preflight only applies to a fresh run")
	}
	// Likewise --dep-force: the forced release rides the workflow input,
	// decided once at the fresh run's start, so only a fresh `run` can
	// carry it — append mode steers a pipeline whose dependency was
	// already resolved or never existed.
	if f.depForce && len(rest) > 0 && (rest[0] != "run" || f.appendID != "") {
		return f, nil, errors.New("--dep-force only applies to a fresh run")
	}
	// And it means nothing without the chain it forces past.
	if f.depForce && f.depends == "" {
		return f, nil, errors.New("--dep-force only applies alongside -dep/--depends")
	}
	// The record-driven worker commands (`worker restart all`, `worker
	// restart <name>`, `worker status`) work from the recorded configs
	// alone; an explicit -c there is silently ignored by every step —
	// reject it instead of accepting an option the subcommand never uses.
	// The task log has its own wording: `daedalus log` likewise reads a
	// file by name alone and never touches a config. (The shared message
	// below is pinned verbatim by the worker-status tests, so `log`'s
	// rejection cannot just be appended to it.)
	_, restartNamed := isRestartNamed(rest)
	if f.configSet {
		if isTaskLog(rest) {
			return f, nil, errors.New("-c/--config does not apply to daedalus log")
		}
		if isRestartAll(rest) || restartNamed || isWorkerStatus(rest) {
			return f, nil, errors.New("-c/--config does not apply to worker restart all, restart <worker>, or worker status")
		}
		// The record-driven dash commands (`dash status`, `dash stop`,
		// `dash list` — the metrics spelling included) read the daemon's
		// pid and status files alone — the shared message above is pinned
		// verbatim by the worker-status tests, so these get their own
		// wording rather than a silent no-op -c.
		if isMetricsRecordRead(rest) {
			return f, nil, errors.New("-c/--config does not apply to dash status, stop, or list")
		}
	}
	// -t/--type is the run-config counterpart: the record-driven worker
	// commands act from the records alone and revive the daemon untyped, so
	// a -t there could only invert the invoked intent silently — reject it.
	if f.workerType != "" && (isRestartAll(rest) || restartNamed || isWorkerStatus(rest)) {
		return f, nil, errors.New("-t/--type does not apply to worker restart all, restart <worker>, or worker status")
	}
	// -t/--type on `run` would shape the daemon the worker preflight starts
	// — but a run always needs the main-queue poller, and a test-only
	// daemon serves none: it would pass the preflight's status-file
	// handshake while the workflow waits for a poller that never comes. A
	// run-started daemon therefore always comes up untyped (both pollers),
	// and the flag is rejected here where it cannot be honored — typing a
	// daemon stays an explicit `worker start`/`worker restart` concern.
	if f.workerType != "" && len(rest) > 0 && rest[0] == "run" {
		return f, nil, errors.New("-t/--type does not apply to daedalus run — the worker it starts comes untyped (both pollers); type one with `daedalus worker start -t <type>`")
	}
	// The sweep's last -t gap is everything else that still parses the
	// flag: `worker stop` drains whatever daemon is running, `worker
	// wakeup` interrupts one session's heartbeat, and no non-worker
	// command reads a daemon's type — a -t there could only suggest a
	// scoping that never happens. Reject it like the cases above instead
	// of accepting a silent no-op (they stay ahead of this one so their
	// wording can keep naming the record-driven commands and run).
	if f.workerType != "" && len(rest) > 0 && !isTypedWorker(rest) {
		return f, nil, errors.New("-t/--type only applies to worker start, bare worker restart, and worker foreground")
	}
	// --status switches `log` from the raw file to the status brief;
	// anywhere else it would be an option the subcommand ignores — reject
	// it.
	if f.status && !isTaskLog(rest) {
		return f, nil, errors.New("--status only applies to daedalus log <workflow-id>")
	}
	// -v/--verbose is `status`'s detail switch; anywhere else it would be
	// an option the subcommand ignores — reject it. A `-v` ahead of every
	// positional word never reaches here (the parse loop leaves it as the
	// version flag for the dispatch's args[0] short-circuit).
	if f.verbose && (len(rest) == 0 || rest[0] != "status") {
		return f, nil, errors.New("verbose only applies to daedalus status")
	}
	// -cot is `log`'s other mode switch — the chain-of-thought view, read
	// from Temporal history; anywhere else it would be an option the
	// subcommand ignores, exactly like --status above.
	if f.cot && !isTaskLog(rest) {
		return f, nil, errors.New("-cot only applies to daedalus log <workflow-id>")
	}
	// -cot-n shapes only the -cot view — without it there is nothing to
	// tail — so it is rejected anywhere -cot itself would be.
	if f.cotN >= 0 && !f.cot {
		return f, nil, errors.New("-cot-n only applies to daedalus log <workflow-id> -cot")
	}
	// One log invocation prints one view: the raw file, the brief, or the
	// CoT — never a mixture.
	if f.status && f.cot {
		return f, nil, errors.New("--status and -cot are mutually exclusive")
	}
	// --yes is likewise `wipe`'s only switch — it skips that command's
	// destructive-erase confirmation and has no meaning anywhere else.
	if f.yes && len(rest) > 0 && rest[0] != "wipe" {
		return f, nil, errors.New("--yes only applies to daedalus wipe <workflow-id>")
	}
	// And --rotate-keys is the dash boot's switch: it shapes the managed
	// key pool's serving order inside the daemon process, so every other
	// subcommand could only parse it to drop it — reject it instead of
	// accepting a silent no-op (the same posture as -t/--type's sweeps
	// above; the record-driven dash actions take the daemon's own argv
	// face and no flags of their own, so dash status, stop, and list
	// reject it here via the same isMetricsRecordRead sweep -c uses).
	if f.rotateKeys && (len(rest) == 0 || rest[0] != "dash" || isMetricsRecordRead(rest)) {
		return f, nil, errors.New("--rotate-keys only applies to daedalus dash")
	}
	return f, rest, nil
}

// isTaskLog reports whether rest is `daedalus log <workflow-id>` — the
// record-free task-log read.
func isTaskLog(rest []string) bool {
	return len(rest) == 2 && rest[0] == "log"
}

// isTypedWorker reports whether rest is a worker invocation that brings
// its daemon up from the invoking command line — the only paths -t/--type
// reaches: bare `worker` and `worker start` (start is the default action),
// the bare restart, and foreground. The record-driven restarts act from
// their recorded configs, stop signals whatever daemon runs, and wakeup
// interrupts one session — none of them reads a type.
func isTypedWorker(rest []string) bool {
	if len(rest) == 1 && rest[0] == "worker" {
		return true
	}
	return len(rest) == 2 && rest[0] == "worker" &&
		(rest[1] == "start" || rest[1] == "restart" || rest[1] == "foreground")
}

// commandPos returns the index of args' first non-flag word — the position
// parseFlags treats as the subcommand — skipping global flags and the
// values value-taking ones consume, the same grammar completion.go's scan
// follows. -1 when args carry no positional word.
func commandPos(args []string) int {
	pos := 0
	for pos < len(args) {
		if s, ok := flagTable[args[pos]]; ok {
			pos++
			if s.value && pos < len(args) {
				pos++
			}
			continue
		}
		if strings.HasPrefix(args[pos], "-") && strings.Contains(args[pos], "=") {
			pos++
			continue
		}
		return pos
	}
	return -1
}

// restartForceFrom reports the first args index at which -f/--force mean
// force: after the `worker restart` command prefix. The re-scope is
// positional, not global — flags parse from anywhere, so a -f before the
// prefix is still run's --file (rejected outside run by the rule below),
// and only a token after `worker restart` re-scopes.
func restartForceFrom(args []string) int {
	if p := commandPos(args); p >= 0 && p+1 < len(args) && args[p] == "worker" && args[p+1] == "restart" {
		return p + 2
	}
	return len(args)
}

// stripRestartForce drops the restart scope's force flags from a copy of
// args, leaving the positional shape the restart matchers (worker.go) and
// the dispatch's arity guard compare. On parseFlags' rest — where an
// accepted force flag is already consumed — it is a no-op; the raw
// invocation words are where it does its work.
func stripRestartForce(args []string) []string {
	from := restartForceFrom(args)
	out := make([]string, 0, len(args))
	for i, a := range args {
		if i >= from && (a == "-f" || a == "--force") {
			continue
		}
		out = append(out, a)
	}
	return out
}

// resolveConfigPath locates the configuration when -c/--config is absent:
// ./config.yaml first (a deployment kept in the working directory), then
// ./.daedalus/config.yaml (the repo-local config of the repo the invoking
// shell sits in), then ~/.config/daedalus/config.yaml (the user-level home),
// so worker and client commands work from any directory. An explicit -c is
// honored verbatim. The path is returned absolute so the re-exec'd daemon
// child does not depend on the working directory it inherited at start time.
func resolveConfigPath(given string) (string, error) {
	if given != defaultConfigPath {
		return filepath.Abs(given)
	}
	if _, err := os.Stat(defaultConfigPath); err == nil {
		return filepath.Abs(defaultConfigPath)
	}
	repoLocal := filepath.Join(".daedalus", defaultConfigPath)
	if _, err := os.Stat(repoLocal); err == nil {
		return filepath.Abs(repoLocal)
	}
	fallback, err := homeConfigPath()
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(fallback); err == nil {
		return fallback, nil
	}
	return "", fmt.Errorf("no config found — looked for ./%s, ./%s, and %s (pass -c, or `daedalus init` into one of them)",
		defaultConfigPath, repoLocal, fallback)
}

// runLocalConfigPath reports the project-local config of a fresh
// `daedalus run <repo-path>`: <repo-path>/.daedalus/config.yaml, when the
// target repo carries one. It replaces the default config outright —
// config.Load reads this file alone, no fields merge from the default —
// while an explicit -c/--config still wins over it. It also wins over the
// cwd source in resolveConfigPath: `run <other-repo>` invoked from inside a
// repo carrying its own .daedalus/config.yaml must configure the run for
// the target repo, not the shell's cwd. Append mode has no
// repo path, so there is nothing to look up. The path is returned
// absolute, matching resolveConfigPath.
func runLocalConfigPath(args []string, f flags) (string, bool) {
	if args[0] != "run" || f.configSet || f.appendID != "" || len(args) < 2 {
		return "", false
	}
	local := filepath.Join(args[1], ".daedalus", "config.yaml")
	if _, err := os.Stat(local); err != nil {
		return "", false
	}
	abs, err := filepath.Abs(local)
	if err != nil {
		return "", false
	}
	return abs, true
}

// homeConfigPath is the config's fallback location under the user-level
// config home, ~/.config/daedalus.
func homeConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, homeConfigDir, defaultConfigPath), nil
}

// resolveBranchPrefix picks a new run's branch prefix: -p/--prefix wins for
// this run; otherwise the config's (already validated and defaulted)
// branch_prefix applies.
func resolveBranchPrefix(flagPrefix, configPrefix string) string {
	if flagPrefix != "" {
		return flagPrefix
	}
	return configPrefix
}

// readTaskFile reads the task description given via -f/--file. A glob
// pattern (e.g. notes/*.md) expands to every matching file, concatenated
// in lexical order; a plain path is read as-is. Directories matching a
// glob are skipped rather than failing the read.
func readTaskFile(pattern string) (string, error) {
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return "", fmt.Errorf("read task file: %w", err)
	}
	var parts []string
	for _, match := range matches {
		info, err := os.Stat(match)
		if err != nil {
			return "", fmt.Errorf("read task file: %w", err)
		}
		if info.IsDir() {
			continue
		}
		data, err := os.ReadFile(match)
		if err != nil {
			return "", fmt.Errorf("read task file: %w", err)
		}
		parts = append(parts, string(data))
	}
	if len(parts) == 0 {
		if !strings.ContainsAny(pattern, `*?[\`) {
			// A plain path Glob found nothing for doesn't exist (Glob
			// stats it and returns no matches): surface the real error
			// rather than a generic "no matching files".
			if _, err := os.Stat(pattern); err != nil {
				return "", fmt.Errorf("read task file: %w", err)
			}
		}
		return "", fmt.Errorf("read task file: %s: no matching files", pattern)
	}
	return strings.Join(parts, "\n\n"), nil
}

// runPrompt resolves the task description for `daedalus run`: the content of
// the file given via -f/--file, or the trailing positional argument — exactly
// one of the two. args are the positional arguments after the subcommand
// (<repo-path> <issue-id> ["<prompt>"]).
func runPrompt(taskFile string, args []string) (string, error) {
	switch {
	case taskFile != "" && len(args) == 2:
		return readTaskFile(taskFile)
	case taskFile == "" && len(args) == 3:
		return args[2], nil
	case taskFile != "":
		return "", errors.New(`-f/--file replaces the "<prompt>" argument — pass either, not both`)
	default:
		return "", errors.New(`run takes <repo-path> <issue-id> "<prompt>"`)
	}
}

// workflowNames lists the registered workflow names, comma-separated.
func workflowNames() string {
	names := make([]string, 0, len(workflowRegistry))
	for name := range workflowRegistry {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// newClient connects to the Temporal frontend described by cfg (shared
// implementation in internal/runstart).
func newClient(cfg config.Config) (client.Client, error) {
	return runstart.NewClient(cfg)
}
