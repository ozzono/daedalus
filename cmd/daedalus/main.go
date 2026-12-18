// Command daedalus is the entrypoint for the Daedalus control plane: it runs
// Temporal workers and starts feature-development pipelines. main is a thin
// dispatch router: argument parsing lives in flags.go, the help screens in
// help.go, and each command's implementation in its own file (pipeline.go,
// worker.go, worker_run.go, worker_status.go, report.go, metrics.go,
// recapture.go, tasklog.go).
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/template"
	"github.com/ozzono/daedalus/internal/version"
)

// initProfiles are the profile arguments `daedalus init` accepts: each
// samples config-example.yaml down to the base configuration plus that
// feature's blocks (config.ExampleYAMLFor) — also the probe's candidates at
// the position after "init" (completion.go).
var initProfiles = []string{"prompt", "slim"}

func main() {
	// The hidden completion probe is answered before anything else: its
	// words are not real arguments (flags among them are candidates, not
	// options to parse), and it prints nothing but its candidates — one
	// per line, exit 0. Only the workflow-id positions may reach past
	// that (completion.go's id sources: a config resolution and a bounded
	// Temporal query), and every failure there degrades to an empty
	// reply, never an error or a hang past their timeout.
	if len(os.Args) > 1 && os.Args[1] == "__complete" {
		for _, c := range complete(os.Args[2:]) {
			fmt.Println(c)
		}
		return
	}
	configPath, args, err := parseFlags(os.Args[1:])
	if err != nil {
		usageFail("%v", err)
	}
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(1)
	}

	// "daedalus <command> --help" (and -h/help): the command's detailed
	// help screen. Checked before config resolution so help works even
	// where no config can be found.
	if len(args) == 2 && (args[1] == "-h" || args[1] == "--help" || args[1] == "help") {
		if h, ok := commandHelp[args[0]]; ok {
			fmt.Print(h)
			return
		}
	}

	// "daedalus worker <action> --help" (and -h/help): the sub-action's own
	// screen — its arguments plus the flags it accepts and the ones it
	// rejects. Also answered before config resolution: "worker start -h"
	// used to die at the config lookup before its own dispatch, and an
	// action's flag rules must not depend on a loadable config. A word
	// naming no action fails right here with the usual unknown-action
	// diagnostic — also without a config, and unreachable by any legitimate
	// invocation, since every real action has a screen.
	if len(args) == 3 && args[0] == "worker" &&
		(args[2] == "-h" || args[2] == "--help" || args[2] == "help") {
		h, ok := workerActionHelp[args[1]]
		if !ok {
			usageFail("unknown worker action %q (%s)", args[1], strings.Join(workerActions, ", "))
		}
		fmt.Print(h)
		return
	}

	// Every subcommand except the no-config ones (help, version, init,
	// completion, the record-driven worker and dash commands — `worker
	// restart all`, `worker restart <name>`, `worker status`, `dash
	// status`, `dash stop`, and `dash list` (flag tail included),
	// which read only the recorded daemon files — and `log`, which reads a
	// file by name alone) loads a configuration; resolve its location once,
	// up front, so the subcommand — and the daemon `worker start`
	// re-executes — agree on it wherever the CLI is invoked from.
	_, restartNamed := isRestartNamed(args)
	switch {
	case args[0] == "-h", args[0] == "--help", args[0] == "help",
		args[0] == "-v", args[0] == "--version", args[0] == "version", args[0] == "init",
		args[0] == "log", args[0] == "completion",
		isRestartAll(args), restartNamed, isWorkerStatus(args), isMetricsRecordRead(args):
	default:
		// A fresh `run <repo-path>` prefers the repo's own project-local
		// config over the default resolution (see runLocalConfigPath);
		// everything else resolves the usual way.
		if local, ok := runLocalConfigPath(args, configPath); ok {
			configPath.configPath = local
		} else {
			path, err := resolveConfigPath(configPath.configPath)
			if err != nil {
				exitf("load config: %v", err)
			}
			configPath.configPath = path
		}
	}

	switch args[0] {
	case "-h", "--help", "help":
		fmt.Print(usage)
	case "-v", "--version", "version":
		fmt.Println(version.String())
	case "init":
		// Bare init writes the full example, refusing to overwrite;
		// profile arguments regenerate it as the base plus the requested
		// slices. `init prompt <dir>` is the one three-word form: a second
		// word naming no profile is a prompt-override directory to
		// scaffold (samples plus README) ahead of the prompt-profile
		// example.
		if len(args) == 1 {
			if err := writeExampleConfig("."); err != nil {
				fail("init", err)
			}
		} else if len(args) == 3 && args[1] == "prompt" && !slices.Contains(initProfiles, args[2]) {
			scaffoldPromptOverrides(args[2])
		} else {
			writeProfiledExample(args[1:])
		}
	case "config":
		// daedalus config — print the resolved config path plus every
		// config field, the file's pre-defaults view.
		if len(args) != 1 {
			usageFail("config takes no arguments")
		}
		raw, err := config.LoadRaw(configPath.configPath)
		if err != nil {
			exitf("load config: %v", err)
		}
		fmt.Printf("# config: %s\n", configPath.configPath)
		out, err := raw.RenderYAML()
		if err != nil {
			fail("config", err)
		}
		fmt.Print(out)
	case "list":
		// daedalus list [max] — the most recent sessions, newest first.
		max := 10
		if len(args) == 2 {
			n, err := strconv.Atoi(args[1])
			if err != nil || n <= 0 {
				usageFail("list takes an optional maximum number of sessions (got %q)", args[1])
			}
			max = n
		} else if len(args) > 2 {
			usageFail("list takes at most one argument")
		}
		cfg := loadConfig(configPath.configPath)
		if err := listPipelines(cfg, max); err != nil {
			fail("list", err)
		}
	case "status":
		// daedalus status [-v] — the at-a-glance liveness read for this
		// config's task queue: active runs (running + queued, with the
		// queued count broken out) and live workers, or one idle line.
		// Observational: unlike `worker status`, no recapture side
		// effect. -v/--verbose adds the detailed faces (context line,
		// per-worker rows, runs by id, sleeping runs, the keys block).
		if len(args) != 1 {
			usageFail("status takes no arguments")
		}
		cfg := loadConfig(configPath.configPath)
		if err := runStatus(cfg, configPath.configPath, configPath.verbose); err != nil {
			fail("status", err)
		}
	case "worker":
		// daedalus worker [start|stop|status|restart|foreground|wakeup] —
		// default start runs the worker as a detached daemon. `restart`
		// additionally takes `all` (or --all) to restart every worker on
		// record in one call, or a worker name (`restart <id>`) to restart
		// that one worker from its recorded config, from any directory.
		// `wakeup <workflow-id>` interrupts a running session's quota
		// heartbeat so the round resumes past a recovered provider.
		action := "start"
		all := false
		var restartName string
		if len(args) >= 2 {
			action = args[1]
		}
		if isRestartAll(args) {
			all = true
		} else if name, ok := isRestartNamed(args); ok {
			restartName = name
		} else if action == "wakeup" {
			if len(args) != 3 {
				usageFail("wakeup takes <workflow-id>")
			}
		} else if action != "report" && len(stripRestartForce(args)) > 2 {
			// report forwards its own flags (--json, --table) to its parse.
			// The restart scope's force flags do not count toward the
			// action's argument budget.
			usageFail("worker takes at most one action")
		}
		// The record-driven worker commands (`restart all`, `restart
		// <name>`, `status`) work purely from the recorded per-worker
		// configs and must not depend on whatever the invoking directory
		// resolves to; every other action needs the CLI's config (report
		// resolves and loads it itself).
		var cfg config.Config
		if !(action == "restart" && (all || restartName != "")) && action != "status" && action != "report" {
			cfg = loadConfig(configPath.configPath)
		}
		switch action {
		case "start":
			if err := workerStart(cfg, configPath.configPath, configPath.workerType); err != nil {
				fail("worker start", err)
			}
		case "stop":
			if err := workerStop(cfg); err != nil {
				fail("worker stop", err)
			}
		case "status":
			if err := workerStatusAll(); err != nil {
				fail("worker status", err)
			}
		case "restart":
			switch {
			case all:
				if err := workerRestartAll(configPath.force); err != nil {
					fail("worker restart", err)
				}
			case restartName != "":
				if err := workerRestartNamed(restartName, configPath.force); err != nil {
					fail("worker restart", err)
				}
			default:
				// The bare restart forwards the invoking command's run type;
				// the record-driven paths above pass none (untyped revival).
				if err := workerRestart(cfg, configPath.configPath, configPath.workerType, configPath.force); err != nil {
					fail("worker restart", err)
				}
			}
		case "wakeup":
			// Interrupt a running session's quota heartbeat — the automated
			// "the provider recovered, resume now" lever. Needs the config
			// for the Temporal connection and the owning task queue.
			if err := wakeupPipeline(cfg, args[2]); err != nil {
				fail("worker wakeup", err)
			}
		case "report":
			// daedalus worker report — the usage report for this config's
			// worker alone (Q7). runReport resolves and loads the config
			// itself, so the guard above skips the pre-load.
			if err := runReport(configPath.configPath, args[2:]); err != nil {
				fail("worker report", err)
			}
		case "foreground":
			// Run attached to this terminal — the daemon child's mode, and
			// the way to debug a worker that will not start. Prompt
			// overrides resolve and validate here, the one place that knows
			// the config file's directory: a bad override fails the start
			// before any poller registers, never mid-round.
			if cfg.Prompt != "" {
				if err := template.LoadOverrides(cfg.Prompt, filepath.Dir(configPath.configPath)); err != nil {
					fail("worker", err)
				}
			}
			if err := runWorker(cfg, configPath.workerType); err != nil {
				fail("worker", err)
			}
			if os.Getenv(daemonEnv) == "1" {
				pidFile, _, _ := daemonPaths(cfg.WorkerName())
				removeOwnPidFile(pidFile)
			}
		default:
			usageFail("unknown worker action %q (%s)", action, strings.Join(workerActions, ", "))
		}
	case "run":
		cfg := loadConfig(configPath.configPath)
		if configPath.appendID != "" {
			// Append mode: no repo path or issue id — just a prompt (or
			// -f file) for the pipeline that is already running.
			var prompt string
			switch {
			case configPath.taskFile != "" && len(args) == 1:
				p, err := readTaskFile(configPath.taskFile)
				if err != nil {
					exitf("%v", err)
				}
				prompt = p
			case configPath.taskFile == "" && len(args) == 2:
				prompt = args[1]
			default:
				usageFail(`run -a/--append takes <workflow-id> "<prompt>" (or -f <file>)`)
			}
			// Append mode still needs a live worker — the guidance signal is
			// consumed by a round's poller — so the worker preflight applies
			// here too. The repo check does not: an append targets an
			// already-running pipeline and never touches the repo.
			if err := ensureWorkerActive(cfg, configPath.configPath); err != nil {
				fail("run", err)
			}
			if err := guidePipeline(cfg, configPath.appendID, prompt); err != nil {
				fail("run", err)
			}
		} else {
			prompt, err := runPrompt(configPath.taskFile, args[1:])
			if err != nil {
				usageFail("%v", err)
			}
			folders, err := resolveFolderGrants(configPath.folders, configPath.taskFile)
			if err != nil {
				usageFail("%v", err)
			}
			// The slim flow's config gate: slim: true reroutes a run whose
			// -w was left at its default to the slim flow — the
			// micro-stepped atomic loop for limited models. An explicit
			// -w/--workflow always wins.
			workflowName := configPath.workflow
			if workflowName == defaultWorkflowName && !configPath.workflowSet && cfg.Slim.Enabled {
				workflowName = "slim"
			}
			// The slim input gate runs before any submission side effect:
			// the task input is shrunk (internal/shrink), capped against
			// slim.max_input_tokens, and the shrunken text — never the
			// original — is what the workflow embeds when it passes.
			if workflowName == "slim" {
				if prompt, err = slimInputGate(prompt, cfg); err != nil {
					exitf("%v", err)
				}
			}
			err = startPipelineFolders(cfg, configPath.configPath, workflowName, args[1], args[2], prompt, configPath.taskFile, configPath.taskPath, configPath.detach,
				configPath.skipPreflight, configPath.depForce, resolveBranchPrefix(configPath.branchPrefix, cfg.BranchPrefix), configPath.agentCLI, folders, configPath.depends)
			if err != nil {
				fail("run", err)
			}
		}
	case "guide":
		if len(args) != 3 {
			usageFail(`guide takes <workflow-id> "<message>"`)
		}
		cfg := loadConfig(configPath.configPath)
		if err := guidePipeline(cfg, args[1], args[2]); err != nil {
			fail("guide", err)
		}
	case "continue":
		if len(args) != 3 {
			usageFail(`continue takes <workflow-id> "<prompt>"`)
		}
		cfg := loadConfig(configPath.configPath)
		if err := continuePipeline(cfg, args[1], args[2], configPath.detach, configPath.agentCLI); err != nil {
			fail("continue", err)
		}
	case "attach":
		if len(args) != 2 {
			usageFail("attach takes <workflow-id>")
		}
		cfg := loadConfig(configPath.configPath)
		if err := attachPipeline(cfg, args[1]); err != nil {
			fail("attach", err)
		}
	case "wipe":
		// daedalus wipe <workflow-id> — stop the run if it is still
		// executing, then erase everything daedalus put on disk for it
		// (worktree, branches, session record, task log). Needs the config
		// for the Temporal connection and the owning task queue; --yes
		// skips the interactive confirmation.
		if len(args) != 2 {
			usageFail("wipe takes <workflow-id>")
		}
		cfg := loadConfig(configPath.configPath)
		if err := wipePipeline(cfg, args[1], configPath.yes); err != nil {
			fail("wipe", err)
		}
	case "log":
		// daedalus log <workflow-id> — print the task's captured log;
		// --status prints a status brief instead; -cot prints the run's
		// chain-of-thought logs from Temporal history instead. Raw and
		// --status read the file by name alone: no config, no temporal.
		// -cot dials Temporal at the resolved config's host, else the
		// default (the config is looked up inside runTaskLogCot, so log
		// stays config-exempt at dispatch).
		if len(args) != 2 {
			usageFail("log takes <workflow-id>")
		}
		if configPath.cot {
			runTaskLogCot(args[1], configPath.cotN)
			return
		}
		runTaskLog(args[1], configPath.status)
	case "completion":
		// daedalus completion bash|zsh — print the tab-completion installer
		// script for the named shell, for eval-ing into a shell rc: the
		// script calls the __complete probe, so it self-updates with the
		// binary and daedalus writes no files of its own.
		if len(args) != 2 || (args[1] != "bash" && args[1] != "zsh") {
			usageFail("completion takes bash or zsh")
		}
		fmt.Print(completionScript(args[1]))
	case "metrics", "dash":
		// daedalus dash [start|stop|restart|status|list|foreground] —
		// the host-global metrics daemon. start (the default) launches it
		// detached; stop, status, and list are record-driven, reading the
		// daemon's pid and status files alone. "metrics" is the pre-dash
		// spelling, kept as a hidden compatibility alias.
		action := "start"
		if len(args) >= 2 {
			action = args[1]
		}
		// list parses its own flags below; every other action takes no
		// positionals, and an extra word is a typo to fail on, not
		// something to drop. start and restart take --no-auth (the skip
		// that boots the store locked) or --reset-pw (prompt a new
		// password twice, wipe the managed keys, seal fresh) — the two
		// are contradictory and cannot be combined.
		noAuth := false
		resetPw := false
		// --rotate-keys (parsed above, dash-scoped) is a daemon-boot flag:
		// start/restart hand it to the detached child's argv so the
		// flag survives the re-exec, and foreground passes it straight
		// through — anywhere else it would silently no-op.
		var childFlags []string
		if configPath.rotateKeys {
			childFlags = append(childFlags, "--rotate-keys")
		}
		if action == "start" || action == "restart" {
			for _, a := range args[min(2, len(args)):] {
				switch a {
				case "--no-auth":
					if resetPw {
						usageFail("dash %s: --no-auth and --reset-pw are contradictory — pick one", action)
					}
					noAuth = true
				case "--reset-pw":
					if noAuth {
						usageFail("dash %s: --no-auth and --reset-pw are contradictory — pick one", action)
					}
					resetPw = true
				default:
					usageFail("dash %s takes no arguments beyond --no-auth|--reset-pw", action)
				}
			}
		} else if action != "list" && len(args) > 2 {
			usageFail("dash %s takes no arguments", action)
		}
		var cfg config.Config
		if action != "status" && action != "stop" && action != "list" {
			cfg = loadConfig(configPath.configPath)
		}
		switch action {
		case "start":
			if err := metricsStart(cfg, configPath.configPath, noAuth, resetPw, childFlags...); err != nil {
				fail("dash start", err)
			}
		case "stop":
			if err := metricsStop(); err != nil {
				fail("dash stop", err)
			}
		case "restart":
			if err := metricsRestart(cfg, configPath.configPath, noAuth, resetPw, childFlags...); err != nil {
				fail("dash restart", err)
			}
		case "status":
			if err := metricsStatus(); err != nil {
				fail("dash status", err)
			}
		case "list":
			if err := runMetricsList(args[2:]); err != nil {
				fail("dash list", err)
			}
		case "foreground":
			// Run attached to this terminal — the daemon child's mode, and
			// the way to debug a daemon that will not start.
			if err := runMetricsDaemon(cfg, configPath.rotateKeys); err != nil {
				fail("dash", err)
			}
			if os.Getenv(daemonEnv) == "1" {
				pidFile, _, _ := metricsPaths()
				os.Remove(pidFile)
			}
		default:
			usageFail("unknown dash action %q (%s)", action, strings.Join(metricsActions, ", "))
		}
	default:
		usageFail("unknown subcommand %q", args[0])
	}
}

// writeProfiledExample regenerates ./config-example.yaml as the base
// configuration plus the requested profile slices — the one init form that
// overwrites an existing file, because a profiled file is a sample of the
// example, not an addition to whatever an earlier init left: there is no
// merging across invocations. Unknown or repeated profiles are a usage
// error.
func writeProfiledExample(names []string) {
	var slim, prompt bool
	for _, n := range names {
		switch n {
		case "prompt":
			if prompt {
				usageFail("init got profile %q twice", n)
			}
			prompt = true
		case "slim":
			if slim {
				usageFail("init got profile %q twice", n)
			}
			slim = true
		default:
			usageFail("unknown init profile %q (available: %s)", n, strings.Join(initProfiles, ", "))
		}
	}
	path := filepath.Join(".", "config-example.yaml")
	if err := os.WriteFile(path, []byte(config.ExampleYAMLFor(slim, prompt)), 0o644); err != nil {
		fail("init", err)
	}
	fmt.Printf("wrote %s — copy to config.yaml and edit\n", path)
}

// exitf prints the formatted diagnostic to stderr and exits nonzero — the
// CLI's uniform failure exit.
func exitf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", a...)
	os.Exit(1)
}

// fail reports a failing subcommand ("<cmd> failed: <err>") and exits.
func fail(cmd string, err error) {
	exitf("%s failed: %v", cmd, err)
}

// usageFail reports an argument error — the message followed by the usage
// text — and exits nonzero.
func usageFail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n\n", a...)
	fmt.Fprint(os.Stderr, usage)
	os.Exit(1)
}

// loadConfig loads a subcommand's configuration, exiting with the shared
// diagnostic when it cannot be read.
func loadConfig(path string) config.Config {
	cfg, err := config.Load(path)
	if err != nil {
		exitf("load config: %v", err)
	}
	return cfg
}
