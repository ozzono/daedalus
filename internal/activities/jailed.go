package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"

	"github.com/ozzono/daedalus/internal/config"
	"github.com/ozzono/daedalus/internal/metricsrelay"
	"github.com/ozzono/daedalus/internal/shrink"
)

// jailResult captures the jailed process's output streams separately: the
// verdict parser must see stdout only, so trailing stderr noise cannot flip
// a verdict, while stderr stays available for error reporting.
type jailResult struct {
	Stdout string
	Stderr string
}

// jailedAgentCLI returns the jailed agent CLI, its headless flags, and the
// output-mode flags for full agent rounds. The selection (config.yaml
// `agent`, default claude) travels via the worker's environment like the
// provider settings: DAEDALUS_AGENT, exported at worker startup. A run
// started with `run -cli/--cli` overrides it per run — agent wins over the
// environment here; empty means no override. Every CLI except aider reads
// the prompt from piped stdin (aider has no stdin mode — runJailedRound
// bridges it through --message-file); each headless flag set approves every
// tool call, which is only safe inside the jail. A removed agent
// (recorded on an in-flight workflow the binary predates) errors — never
// a silent fallback that would run the round on a different CLI and drop
// its recorded session. The returned triple is the CLI's fixed contract:
// every caller re-derives it (agentResumeArgs composes resumes from it,
// the jailed-round builder re-derives the headless set), so per-round
// argv extras never ride through here — they travel as an explicit
// extraArgs parameter on runJailedRoundFolders, appended behind the
// headless set for the one CLI whose contract pins them (hands — see
// runJailedRoundFolders).
func jailedAgentCLI(agent string) (selected string, headless, output []string, err error) {
	if agent == "" {
		agent = os.Getenv("DAEDALUS_AGENT")
	}
	switch agent {
	case "amp":
		return "", nil, nil, fmt.Errorf("agent %q was removed from daedalus (deprecated): restart the run with -cli <agent> naming a shipped CLI — a silent fallback would run the round on a different agent and drop its recorded session", agent)
	case "opencode":
		// opencode reads the prompt from piped stdin; --auto approves
		// everything not explicitly denied. Plain text
		// mode, so Thinking stays empty; capturing it means parsing
		// opencode's --format json event stream. The run subcommand supports
		// --auto and -m; --standalone is not supported in OpenCode 1.19.5
		// (verified on the worker host) and would cause the process to exit
		// before agent work begins.
		return "opencode", []string{"run", "--auto"}, nil, nil
	case "pi":
		// -p is pi's print mode: one prompt (piped stdin is merged into it,
		// matching the transport below), response printed, exit. pi has no
		// permission-approval flag by design — built-in tools run with the
		// process's permissions, which is what the jail is for, and
		// non-interactive modes ignore untrusted project resources, so no
		// project trust is granted inside the worktree. --mode json emits
		// JSON lines in pi's own schema (session header, message_end,
		// usage on message_update) — a parser branch of its own
		// (parsePiStream).
		// Auth rides the provider env vars (ANTHROPIC_API_KEY, ...) the
		// worker already exports — except the openai section, whose env
		// vars pi only half-reads (key yes, base URL no): those rounds are
		// bridged through the host's ~/.pi/agent/models.json per round
		// instead (stagePiProvider in runJailedRound). The host ~/.pi tree
		// reaches the jail through the explicit read-write mount
		// (piJailMounts, wired in runJailedRoundFolders): ai-jail 3.x
		// defaults agent-state mounting off, so the pi preset's ~/.pi
		// bridge (probe-verified on 2.x with a fake pi) no longer happens.
		// With that mount, pi's host auth.json really does take priority
		// over these env vars for the same provider (pi's documented
		// resolution order) — a stale host /login wins, so keep auth.json
		// clean or aligned. The same mount is what makes the session
		// tracking below work: the host sees ~/.pi/agent/sessions.
		return "pi", []string{"-p"}, []string{"--mode", "json"}, nil
	case "codex":
		// codex exec is the headless entry: it reads the prompt from piped
		// stdin (probe-verified banner, codex-cli 0.160.0:
		// "Reading additional input from stdin..."), and
		// --dangerously-bypass-approvals-and-sandbox is codex's own lever
		// for "environments that are externally sandboxed" — which is
		// exactly the jail; codex's own --worktree/-C stay unset, daedalus
		// owns the worktree cwd. Output is plain text, so Thinking stays
		// empty and the raw stdout is the round's text. codex speaks only
		// OpenAI wire formats, so an anthropic-section round has no codex
		// channel at all (pi's asymmetry class — see
		// backlog/bugs/pi-anthropic-fallback-unserveable.md); the openai
		// section is bridged per invocation by stageCodexProvider, and the
		// state dir the jail must bridge for auth and session tracking is
		// resolved by codexJailMounts.
		return "codex", []string{"exec", "--dangerously-bypass-approvals-and-sandbox"}, nil, nil
	case "hands":
		// `hands round` is the headless entry: it reads the prompt from
		// piped stdin (probe-verified 2026-10-25 on the
		// installed binary), and --format json emits hands's own typed
		// event protocol (parseHandsStream) — terminal delivered/partial/
		// failed events replacing exit-code inference. hands has no
		// permission surface to approve: its tool set is fixed no-exec
		// (list/read/grep/glob/note/edit/write/webfetch/deliver — probed
		// from the round's own tools array), so the headless set carries
		// only the subcommand and the format. The provider wiring stages
		// per round through the jail mount (handsJailMounts +
		// stageHandsProvider), not through env vars: hands reads its
		// provider exclusively from $HOME/.config/hands/config.yaml.
		return "hands", []string{"round", "--format", "json"}, nil, nil
	case "aider":
		// DEPRECATED: it keeps working exactly as it does
		// today, but it is no longer changed or maintained — no new flags,
		// fixes, or probes. Its known gaps are accepted limitations, not
		// work items: no id-addressable resume (below), openai-only model
		// wiring (the litellm anthropic probe is still pending), and the
		// uv-tools-only install layout.
		// --yes-always approves every confirmation. (--yes is not a real
		// flag: it only works via argparse prefix abbreviation and would
		// break loudly if a second --yes* option ever appears.)
		// --no-auto-commits keeps aider from committing to the worktree
		// itself — auto-commit is aider's default and would hide the
		// round's edits from the reviewer's `git diff` against HEAD.
		// --no-gitignore stops aider from appending .aider* to the repo's
		// .gitignore — its default does that on every startup, and the
		// hunk would land in every review diff and every preserved
		// branch. Its chat/input history files are pointed into
		// .daedalus-aider/ alongside the staged prompt; see
		// excludeAiderArtifacts for how that stays out of git's sight.
		// Output is plain markdown chat (no JSON mode), taken as-is like
		// opencode's, so no thinking, session id, or usage is captured.
		// The prompt cannot ride stdin (aider has none; whether
		// --message-file - reads stdin is undocumented — check before
		// ever wiring it); runJailedRound stages it into --message-file.
		// Auth: aider reads the provider env vars the worker exports AND
		// .env files — its dotenv load overrides already-set process env
		// (load_dotenv override=True), so outside the jail a .env in the
		// target repo would win over the config-derived exports, base
		// URLs and keys alike. Inside jailed rounds that is moot: the
		// jail masks ./.env to empty (probe-verified) and ~/.env is not
		// among the bridged home dirs, so the exports stand. The flag
		// set is verified against the aider installed on this host
		// (0.86.2) — a rename across releases is the first thing to check
		// if aider rounds start failing on unknown flags. Model selection
		// (--model
		// openai/<model>) and the jail mounts for aider's uv install are
		// wired per-round in runJailedRound — both depend on the round's
		// provider env and the host install, not on this fixed flag set.
		return "aider", []string{"--yes-always", "--no-auto-commits", "--no-gitignore",
			"--chat-history-file", ".daedalus-aider/chat.history.md",
			"--input-history-file", ".daedalus-aider/input.history"}, nil, nil
	default:
		return "claude", []string{"-p", "--dangerously-skip-permissions"}, []string{"--output-format", "json"}, nil
	}
}

// aiderJailMounts resolves the host paths a jailed aider round needs mapped
// into the jail and returns them as ai-jail arguments. ai-jail has no aider
// preset, and its generic passthrough blank-slates /home/hugo — where
// aider's whole uv-tools install lives — so an unmounted round dies at
// execve ("Failed to exec aider", wa-termo 2026-09-24). The install is
// resolved from the real launcher, never from hardcoded uv paths: the
// directory carrying the symlink chain (LookPath's hit, typically
// ~/.local/bin), the tool venv root (<venv>/bin/aider two levels up), and —
// only when the launcher's shebang resolves under it — the uv-managed
// interpreter tree next to tools/. Source and destination are identical on
// purpose: the launcher's shebang and the venv's scripts embed absolute
// host paths, so the jail must see the install exactly where the host has
// it. ponytail: only the uv-tools layout is supported (what this host
// uses); anything else fails the round before launch with the offending
// path named rather than launch into a jail known to be missing the
// interpreter. The `--map src:dst` spelling, git availability in the
// generic-passthrough jail (aider wants git for its repo map even with
// --no-auto-commits), and the launcher's real shebang/symlink form on the
// host follow the host probes of 2026-09-24; this sandbox has no ai-jail
// or aider binary to re-probe any of them.
func aiderJailMounts() ([]string, error) {
	bin, err := exec.LookPath("aider")
	if err != nil {
		return nil, fmt.Errorf("resolve aider on PATH: %w", err)
	}
	real, err := filepath.EvalSymlinks(bin)
	if err != nil {
		return nil, fmt.Errorf("resolve aider launcher %s: %w", bin, err)
	}
	// uv-tools layout shape: the resolved launcher is <venv>/bin/aider.
	if filepath.Base(filepath.Dir(real)) != "bin" {
		return nil, fmt.Errorf("aider launcher %s does not match the expected <venv>/bin layout", real)
	}
	venv := filepath.Dir(filepath.Dir(real))
	paths := []string{filepath.Dir(bin), venv}
	// The launcher's #! line names its interpreter.
	data, err := os.ReadFile(real)
	if err != nil {
		return nil, fmt.Errorf("read aider launcher %s: %w", real, err)
	}
	first := strings.SplitN(string(data), "\n", 2)[0]
	if !strings.HasPrefix(first, "#!") {
		return nil, fmt.Errorf("aider launcher %s has no #! line", real)
	}
	fields := strings.Fields(strings.TrimPrefix(first, "#!"))
	if len(fields) == 0 {
		return nil, fmt.Errorf("aider launcher %s has an empty #! line", real)
	}
	// The shebang names the venv's own interpreter, which uv symlinks
	// into the shared tree — the raw shebang text never carries the tree
	// prefix, so resolve the symlink before comparing. An env-style shebang
	// names no concrete interpreter, so it cannot be mapped or validated:
	// reject it rather than silently launch a round whose interpreter we
	// could not account for.
	if filepath.Base(fields[0]) == "env" {
		return nil, fmt.Errorf("aider launcher %s uses an env-style #! — unsupported install layout", real)
	}
	interp, err := filepath.EvalSymlinks(fields[0])
	if err != nil {
		return nil, fmt.Errorf("resolve aider interpreter %s: %w", fields[0], err)
	}
	// Mount the uv interpreter tree only when the resolved interpreter
	// really sits under it — the venv (.../uv/tools/aider-chat) is a
	// sibling of the python tree (.../uv/python/...), not nested with it.
	// An interpreter copied into the venv (no symlink) is already covered
	// by the venv mount, so no tree mount then.
	pyTree := filepath.Join(filepath.Dir(filepath.Dir(venv)), "python")
	if interp == pyTree || strings.HasPrefix(interp, pyTree+string(filepath.Separator)) {
		paths = append(paths, pyTree)
	}
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("aider jail mount %s unavailable: %w", p, err)
		}
	}
	// A direct install with no symlink chain puts the launcher inside the
	// venv bin dir itself; mapping the same directory twice is at best
	// confusing, so dedupe.
	uniq := paths[:0]
	for _, p := range paths {
		if !slices.Contains(uniq, p) {
			uniq = append(uniq, p)
		}
	}
	paths = uniq
	args := make([]string, 0, 2*len(paths))
	for _, p := range paths {
		args = append(args, "--map", p+":"+p)
	}
	return args, nil
}

// codexJailMounts resolves the codex state dir a jailed codex round needs
// mapped into the jail and returns it as an ai-jail argument. ai-jail's
// agent-state presets bridge ~/.claude and ~/.pi but not ~/.codex — where
// codex keeps both its auth (auth.json) and the session rollouts the
// tracking (codexTranscriptIDs) reads — so an unmounted round can neither
// authenticate nor record a resumable session. The dir is CODEX_HOME when
// the operator set it, ~/.codex otherwise, and it is mapped read-write at
// its host path: codex resolves both from CODEX_HOME/its default, so the
// jail must see the dir exactly where the host has it, and the rollouts
// must land on the host for a retry to resume them. A missing dir is
// created before spawn (a fresh host has none yet; an empty dir is what
// codex's first session would create anyway) so the mount cannot fail on
// it. ponytail: assembled but never probed against a real ai-jail — this
// sandbox has no binary; that the extra --rw-map nests inside the
// --worktree mount and composes with the bug-mirror/folder-grant maps is
// the same verification class as those blocks. Probe on the first live
// host, alongside them.
func codexJailMounts() ([]string, error) {
	dir, err := codexStateDir()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("prepare codex state dir %s: %w", dir, err)
	}
	return []string{"--rw-map", dir + ":" + dir}, nil
}

// codexStateDir resolves the codex state dir the jail must bridge for auth
// and session tracking: CODEX_HOME when the operator set it, ~/.codex
// otherwise. Shared by the mount (codexJailMounts) and the MCP-port
// derivation (codexMCPPorts), so the config the ports are read from is the
// config the jail actually mounts. The colon cap is the --rw-map
// invariant FolderMounts and the bug-mirror block enforce for their mount
// specs: a colon in the path splits the spec at the wrong boundary.
func codexStateDir() (string, error) {
	dir := os.Getenv("CODEX_HOME")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve codex state dir: %w", err)
		}
		dir = filepath.Join(home, ".codex")
	}
	if strings.ContainsRune(dir, ':') {
		return "", fmt.Errorf("codex state dir %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", dir, ":")
	}
	return dir, nil
}

// piJailMounts resolves the state trees a jailed pi round needs mapped
// into the jail and returns them as ai-jail arguments: ~/.pi first, the
// managed pi-node runtime root second. ai-jail's pi preset used to bridge
// ~/.pi read-write, but 3.x defaults agent-state mounting off
// (--agent-state/--no-agent-state, help text "fresh known-harness
// profiles: off until approved"), so the bridge never happens and the
// unmounted round dies before pi's own code runs — see the pi branch in
// runJailedRoundFolders for the failure evidence. The whole ~/.pi tree
// mounts read-write at its host path — the launcher needs agent/install/,
// the staged provider needs agent/models.json (stagePiProvider), the
// settings merge needs agent/settings.json, and the session tracking needs
// agent/sessions (piSessionsDir) — four uses of one state tree pi owns,
// not four speculative slices, and pi resolves it all from $HOME/.pi, so
// the jail must see the dir exactly where the host has it. No MkdirAll,
// unlike codexJailMounts: the dir is pi's own install tree, not
// daedalus-created state, and a missing dir is an uninstalled pi that
// cannot run regardless — stat it so the round fails loudly before launch
// with the path named. The second mount is the node interpreter tree pi's
// JS entry needs: the launcher chain ends in a `#!/usr/bin/env node`
// script, and the jail passes the worker PATH through, so coreutils env
// finds the node entry, execs it, and Landlock denies the exec — reported
// as `env: 'node': No such file or directory`, exit 127, the not-found
// mimicry that cost the 01a21f28 forensics round (~130ms in, initial
// round 1). ~/.pi maps fine (the two sh wrappers run) but carries no
// interpreter, so the runtime root mounts too, at its exact host path:
// the in-jail PATH entry (`…/pi-node/current/bin`) and the `current`
// symlink both resolve against it. Resolution follows the aider precedent
// (aiderJailMounts): LookPath node in the worker env, EvalSymlinks to the
// real binary, then walk up from its parent dir to the first ancestor
// holding a `current` symlink — the managed pi-node root (e.g.
// ~/.local/share/pi-node/current → v0.87.1). Only that managed layout is
// supported (what this host uses); anything else fails the round before
// launch with the offending path named rather than launch into a jail
// known to be missing the interpreter. `--rw-map`, not `--ro-map`, for
// both mounts: ro-map's exec semantics are unprobed on ai-jail 3.4.0 and
// ~/.pi is already read-write, so one proven primitive everywhere guards
// more than it risks. Errors chain ErrAgentIntegration: a
// mount-resolution failure is a broken local integration, never provider
// exhaustion. The colon caps are the --rw-map invariant codexStateDir
// enforces. ponytail: assembled but never probed against a real ai-jail
// 3.4.0 — this sandbox has no binary; that the extra --rw-map nests inside
// the --worktree mount and composes with the bug-mirror/folder-grant maps
// is the same verification class as the codex block's. Probe on the first
// live host, alongside them.
func piJailMounts() ([]string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("%w: resolve pi state dir: %w", ErrAgentIntegration, err)
	}
	dir := filepath.Join(home, ".pi")
	if strings.ContainsRune(dir, ':') {
		return nil, fmt.Errorf("%w: pi state dir %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", ErrAgentIntegration, dir, ":")
	}
	if _, err := os.Stat(dir); err != nil {
		return nil, fmt.Errorf("%w: pi state dir %s unavailable: %w", ErrAgentIntegration, dir, err)
	}
	args := []string{"--rw-map", dir + ":" + dir}
	node, err := exec.LookPath("node")
	if err != nil {
		return nil, fmt.Errorf("%w: resolve node runtime for pi on PATH: %w", ErrAgentIntegration, err)
	}
	real, err := filepath.EvalSymlinks(node)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve node binary %s: %w", ErrAgentIntegration, node, err)
	}
	root := filepath.Dir(real)
	for {
		parent := filepath.Dir(root)
		if parent == root {
			return nil, fmt.Errorf("%w: node binary %s sits under no managed pi-node root (no `current` symlink ancestor) — unsupported install layout", ErrAgentIntegration, real)
		}
		root = parent
		if fi, statErr := os.Lstat(filepath.Join(root, "current")); statErr == nil && fi.Mode()&os.ModeSymlink != 0 {
			break
		}
	}
	if strings.ContainsRune(root, ':') {
		return nil, fmt.Errorf("%w: node runtime root %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", ErrAgentIntegration, root, ":")
	}
	return append(args, "--rw-map", root+":"+root), nil
}

// codexMCPPorts derives the host loopback ports the mounted codex config
// declares for its MCP servers — the explicit, config-derived half of the
// jail's MCP policy (the 2026-11-15 failed run: the host config's
// [mcp_servers.ai-memory] pointed at a loopback URL the jail argv never
// forwarded, and every MCP call died to the sandbox's closed loopback).
// A jailed codex round keeps its own configured MCP servers reachable, but
// only through the ports its own config names — never a hardcoded or
// ambient port, and never one derived from anywhere but that file. The
// derivation runs once per worker process, not per round: runWorker calls
// it through CodexMCPPorts at worker start and exports the result as
// config.CodexMCPPortsEnv, and the jailed-round builder reads only that
// env var (codexMCPPortsFromEnv). The config file is mounted read-write
// into every jailed codex round (codexJailMounts, for auth and session
// tracking), so a fresh read per launch would let one compromised round
// arm its own host-loopback forwards for every later round — durably, the
// file outliving the run — by writing a single [mcp_servers.*] url line
// into it; resolved at worker start, the set is worker state no round can
// mutate. Only
// 127.0.0.1/localhost URLs yield a port — --forward-port exposes only the
// host's 127.0.0.1 (the same classification jailEgressHosts applies to the
// staged provider URLs); a loopback URL on any other address (127.0.0.2,
// ::1) has no bridgeable grant and is skipped, and a non-loopback MCP URL
// needs no forward at all. stdio MCP servers (a command, no url) yield
// nothing. A config naming no MCP server — a fresh host's absent
// config.toml included — yields no ports and no error: the policy is
// "forward what the mounted config declares", not "require one". An
// unreadable config fails the worker-start resolution (runWorker aborts
// before launching any round): codex itself would run without its
// servers silently, and a silent half-policy is the exact gap this exists
// to close. ponytail: the parse is the line-shaped subset of TOML codex's
// documented [mcp_servers.<name>] / url = "…" form needs (a table-header
// tracker plus the url line), not a whole-TOML parser; a config spelling
// its servers some other way yields no ports, and the round reports the
// transport failure through the integration face rather than a parse
// guess.
func codexMCPPorts() ([]int, error) {
	dir, err := codexStateDir()
	if err != nil {
		return nil, err
	}
	cfgPath := filepath.Join(dir, "config.toml")
	data, err := os.ReadFile(cfgPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read codex config %s: %w", cfgPath, err)
	}
	var ports []int
	inMCP := false
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") {
			inMCP = strings.HasPrefix(line, "[mcp_servers.")
			continue
		}
		if !inMCP {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(key) != "url" {
			continue
		}
		raw := strings.TrimSpace(val)
		// A trailing comment after the closing quote is legal TOML and
		// common in hand-edited configs — cut everything past the closing
		// quote before the strip below, or the value would not end in its
		// quote and the port would be silently lost. A # inside the value
		// (a URL fragment) stays: it precedes the closing quote. An
		// unterminated or unquoted value has no closing quote to cut past
		// and fails the strip below, as before.
		if q := strings.IndexAny(raw, "\"'"); q >= 0 {
			if end := strings.IndexByte(raw[q+1:], raw[q]); end >= 0 {
				raw = raw[:q+end+2]
			}
		}
		if len(raw) >= 2 && (raw[0] == '"' && raw[len(raw)-1] == '"' || raw[0] == '\'' && raw[len(raw)-1] == '\'') {
			raw = raw[1 : len(raw)-1]
		}
		u, perr := url.Parse(raw)
		if perr != nil {
			continue
		}
		host := u.Hostname()
		if host != "localhost" && host != "127.0.0.1" {
			continue
		}
		port := u.Port()
		if port == "" {
			switch u.Scheme {
			case "http":
				port = "80"
			case "https":
				port = "443"
			default:
				continue
			}
		}
		n, nerr := strconv.Atoi(port)
		if nerr != nil || n <= 0 {
			continue
		}
		if !slices.Contains(ports, n) {
			ports = append(ports, n)
		}
	}
	return ports, nil
}

// CodexMCPPorts is the worker-start entry point for the jailed codex
// rounds' MCP-forward derivation (codexMCPPorts): runWorker resolves the
// set once per worker process through it and exports the result as
// config.CodexMCPPortsEnv, and jailed rounds forward exactly that
// env-carried set. See codexMCPPorts for why the derivation must run here
// and not in the jailed-round builder.
func CodexMCPPorts() ([]int, error) {
	return codexMCPPorts()
}

// codexMCPPortsFromEnv reads the worker-exported MCP-forward set
// (config.CodexMCPPortsEnv — the comma-separated ports runWorker derived
// from the codex config at worker start) for the jailed-round builder.
// Unset means the worker derived no ports: no forwards and no error — the
// same load-bearing absence as the other worker exports, whose symmetric
// unset and the daemon-spawn scrub (config.AllWorkerEnvVars) keep a stale
// shell export from arming forwards the config-derived resolution did not
// name. A malformed value fails the round: the only legitimate writer is
// the worker's own export, so garbage names a bug or tampering, and the
// silent half-policy (rounds launching without the servers their config
// names) is the exact gap the forwarding exists to close.
func codexMCPPortsFromEnv() ([]int, error) {
	raw := os.Getenv(config.CodexMCPPortsEnv)
	if raw == "" {
		return nil, nil
	}
	var ports []int
	for part := range strings.SplitSeq(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("parse %s=%s: %q is not a port", config.CodexMCPPortsEnv, raw, part)
		}
		ports = append(ports, n)
	}
	return ports, nil
}

// opencodeJailMounts resolves the opencode state dir a jailed opencode
// round needs mapped into the jail and returns it as an ai-jail argument.
// The generic jail passthrough blank-slates home (ai-jail's agent-state
// presets bridge ~/.claude and ~/.pi only), and opencode keeps its session
// database — and its auth.json — under <data home>/opencode, so an
// unmounted round's sessions die with the sandbox and the host-side
// tracking (opencodeSessionList) never sees them: the mount is what makes
// opencode's resume path real under the jail. The data home is
// XDG_DATA_HOME when the operator set it (opencode's documented data-dir
// root), ~/.local/share otherwise; like codexJailMounts the dir is mapped
// read-write at its host path so the child's own resolution lands on it,
// which requires the child to see the same XDG_DATA_HOME — the caller
// passes it through with --env (the provider-rider pattern) when set. The accepted
// trade is pi's and codex's: the bridged dir carries opencode's
// auth.json, so host login state reaches jailed rounds read-write.
// ponytail: assembled but never probed against a real ai-jail — this
// sandbox has no binary; and that jailed opencode honors XDG_DATA_HOME is
// probe-derived (its documented XDG layout), not exercised live.
func opencodeJailMounts() ([]string, error) {
	dataHome := os.Getenv("XDG_DATA_HOME")
	if dataHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("resolve opencode state dir: %w", err)
		}
		dataHome = filepath.Join(home, ".local", "share")
	}
	dir := filepath.Join(dataHome, "opencode")
	// Same invariant FolderMounts and the bug-mirror block enforce for
	// their --rw-map specs: a colon in the path splits the spec at the
	// wrong boundary.
	if strings.ContainsRune(dir, ':') {
		return nil, fmt.Errorf("opencode state dir %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", dir, ":")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("prepare opencode state dir %s: %w", dir, err)
	}
	return []string{"--rw-map", dir + ":" + dir}, nil
}

// aiMemoryJailMounts resolves the jailed ai-memory option's mounts (config
// ai_memory, exported as the resolved state dir — config.AIMemoryStateEnv)
// and returns them as ai-jail arguments. This is the command interface and
// the only supported ai-memory transport for a jailed round — never the
// MCP HTTP server the host's codex config may also name, and no port is
// forwarded for it (the only MCP ports a round forwards are the ones its
// own codex config declares — the worker-start codexMCPPorts derivation,
// exported as config.CodexMCPPortsEnv). The command resolves like
// every jailed tool: LookPath on the host, symlinks resolved, and — the
// layout the 2026-11-15 run's evidence shows this host uses — a Homebrew
// Cellar install recognized by its /Cellar/ marker, with the whole brew
// prefix mapped read-only because the launcher in <prefix>/bin is a symlink
// into Cellar and the Cellar tool may need the prefix's own interpreters;
// one read-only program mount is the least-knowledge shape that lets the
// installed command run whatever its internal layout. Source and
// destination are identical on purpose: the command's embedded paths must
// resolve where the host has them (the aider pattern). Any other layout
// fails the round with the offending path named rather than launch a round
// known to be missing the command, and an armed option that resolves
// nothing fails the same way — an operator who armed the option wants the
// command, never a silently memory-less round. The state dir is prepared
// before spawn (an empty store dir is what the command's first run would
// create anyway, and the armed option wants the mount to have a real
// target — the codexJailMounts posture). ponytail: assembled but never
// probed against a real ai-jail or a live ai-memory — this sandbox has
// neither, and this task's rounds must not invoke ai-memory by any
// transport; the Cellar rule and the state-dir default (~/.ai-memory,
// overridable by ai_memory.state_dir) are probe-owed on the first live
// host.
func aiMemoryJailMounts(stateDir string) ([]string, error) {
	bin, err := exec.LookPath("ai-memory")
	if err != nil {
		return nil, fmt.Errorf("resolve ai-memory on PATH: %w", err)
	}
	real, err := filepath.EvalSymlinks(bin)
	if err != nil {
		return nil, fmt.Errorf("resolve ai-memory launcher %s: %w", bin, err)
	}
	prefix, ok := cellarPrefix(real)
	if !ok {
		return nil, fmt.Errorf("ai-memory install %s does not match the supported Homebrew Cellar layout (<prefix>/Cellar/<name>/…)", real)
	}
	if strings.ContainsRune(prefix, ':') {
		return nil, fmt.Errorf("ai-memory prefix %s must not contain %q — it composes into the jail's --map <source>:<dest> mount spec", prefix, ":")
	}
	// Same invariant FolderMounts, codexStateDir, and the bug-mirror block
	// enforce for their mount specs: a colon in the path splits the spec at
	// the wrong boundary. (The config load rejects a colon in
	// ai_memory.state_dir; this is the same defense in depth at the
	// consumer.)
	if strings.ContainsRune(stateDir, ':') {
		return nil, fmt.Errorf("ai-memory state dir %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", stateDir, ":")
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("prepare ai-memory state dir %s: %w", stateDir, err)
	}
	return []string{"--map", prefix + ":" + prefix, "--rw-map", stateDir + ":" + stateDir}, nil
}

// cellarPrefix reports the Homebrew prefix a resolved Cellar install sits
// under — the path up to its /Cellar/ component. ok is false for any
// non-Cellar layout.
func cellarPrefix(real string) (string, bool) {
	marker := string(filepath.Separator) + "Cellar" + string(filepath.Separator)
	i := strings.Index(real, marker)
	if i <= 0 {
		return "", false
	}
	return real[:i], true
}

// agentResumeFlag returns the flag that resumes a previous conversation on
// the named CLI — claude: --resume; pi: --session (it takes a session file
// path or a partial UUID, so the full recorded UUID works); opencode: -s
// (on its run subcommand). codex and hands have no flag — their resumes
// are subcommands nested under exec/round (`codex exec resume <id>`,
// `hands resume <id>`), composed whole by agentResumeArgs, and "" marks
// that. ok is false for agents with no id-addressable resume (aider —
// aider's chat history persists to a markdown file, not anything
// id-addressable), whose rounds ignore a set SessionID and always start
// fresh.
func agentResumeFlag(agent string) (flag string, ok bool) {
	switch agent {
	case "claude":
		return "--resume", true
	case "pi":
		return "--session", true
	case "opencode":
		return "-s", true
	case "codex", "hands":
		return "", true
	}
	return "", false
}

// agentResumeArgs composes a resuming round's agent args. claude and pi
// take their resume flag anywhere before the headless set, so the generic
// [flag, id] prefix composes ahead of the fixed agentArgs (see
// jailedAgentCLI) and the headless set still appends at the jail. opencode,
// codex, and hands resume only after their subcommand (opencode:
// `run -s <id>`; codex: `exec resume <id> -`, the `-` pointing the prompt
// at stdin after the id; hands: `resume <id>`, the round subcommand
// replaced), so those three compose the whole post-`--` argv — subcommand
// and fixed headless flags embedded — and runJailedRoundFolders skips its
// own headless append for them (a non-empty caller agent-arg list for
// exactly those CLIs is always such a precomposed round; their fixed list
// is empty except opencode's). Callers gate on agentResumeFlag first: this
// assumes ok was true.
func agentResumeArgs(agent, id string, agentArgs []string) []string {
	flag, _ := agentResumeFlag(agent)
	switch agent {
	case "opencode":
		_, headless, _, _ := jailedAgentCLI(agent)
		// -s belongs to the run subcommand: it composes right after the
		// subcommand head, before the rest of the headless set.
		return append([]string{headless[0], flag, id}, headless[1:]...)
	case "codex":
		_, headless, _, _ := jailedAgentCLI(agent)
		// The resume subcommand nests under exec; the rest of the headless
		// set trails.
		return append([]string{headless[0], "resume", id, "-"}, headless[1:]...)
	case "hands":
		_, headless, _, _ := jailedAgentCLI(agent)
		// resume replaces the round subcommand head; the format flags
		// trail so the resumed stream stays typed like a fresh one.
		return append([]string{"resume", id}, headless[1:]...)
	}
	return append([]string{flag, id}, agentArgs...)
}

// agentConcurrency reads the worker-level cap on concurrent jailed-agent
// rounds, exported at worker startup from config max_concurrent_agent_runs
// (DAEDALUS_MAX_CONCURRENT_AGENT_RUNS). Unset, malformed, or non-positive
// values fall back to the config default.
func agentConcurrency() int {
	if v := os.Getenv("DAEDALUS_MAX_CONCURRENT_AGENT_RUNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return config.DefaultMaxConcurrentAgentRuns
}

// agentLimiter is the process-wide semaphore bounding concurrent jailed
// rounds (agent and reviewer alike — both hit the provider). All of a
// worker's workflows share it: concurrent cold agent sessions compete for
// one provider account, so queuing extras until a slot frees runs every
// round faster than running them all at once.
var (
	limiterOnce sync.Once
	limiter     chan struct{}
)

func agentLimiter() chan struct{} {
	limiterOnce.Do(func() {
		limiter = make(chan struct{}, agentConcurrency())
	})
	return limiter
}

// agentWaiters counts jailed rounds currently queued for a concurrency
// slot — the queue-depth half of the worker's published slot state
// (SlotStats), which `daedalus worker report` surfaces.
var agentWaiters atomic.Int64

// SlotStats reports this worker's jailed-round semaphore state: slots busy
// and total, and rounds currently queued waiting for one. The worker daemon
// publishes it next to its pid file (worker-<name>.status) so `daedalus
// report` can show slot occupancy and queue depth; the counters live here
// because the semaphore does.
func SlotStats() (busy, total, waiting int) {
	lim := agentLimiter()
	return len(lim), cap(lim), int(agentWaiters.Load())
}

// heartbeatInterval is how often a jailed round heartbeats while it waits
// for a semaphore slot or runs. Heartbeats make Temporal's history show a
// long round as alive (without them, a round thinking for forty minutes is
// indistinguishable from a hung one in the UI) and would feed a future
// HeartbeatTimeout; the interval is far below any plausible timeout.
const heartbeatInterval = 30 * time.Second

// slotWaitTimeout bounds how long a jailed round queues for a concurrency
// slot before reporting ErrAgentSlotsBusy. It sits well under the narrowest
// round's StartToClose (the reviewer's review_timeout, 15 minutes by
// default): while queued the round
// produces nothing, so letting the wait run to the budget's end would
// surface as a plain timeout the workflow would count against its timeout
// streak and answer with a continuation prompt for work that never started.
// A var (not a const) so tests can shorten it.
var slotWaitTimeout = 5 * time.Minute

// heartbeatLoop records activity heartbeats every heartbeatInterval until
// done closes or ctx ends. Outside a real activity context (unit tests
// invoke activities directly) the SDK panics by design; like activityLogger,
// the panic is recovered away.
func heartbeatLoop(ctx context.Context, done <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			func() {
				defer func() { recover() }()
				activity.RecordHeartbeat(ctx)
			}()
		}
	}
}

// cotProgressInterval is how often a jailed claude/pi/codex round polls its
// transcript mtimes for CoT output, mirroring heartbeatInterval's cadence.
// A var (not a const) so tests can shorten it.
var cotProgressInterval = 30 * time.Second

// CotProgressSignal is the signal a jailed claude/pi/codex round sends the
// run workflow on each transcript advance: the workflow's receive loop
// upserts LastActivityAt with the RFC3339 mtime the payload carries, so the
// column tracks the round's CoT output mid-round, not only at round
// boundaries (workflow-side touch()).
const CotProgressSignal = "cot-progress"

// cotProgressClient is the worker's Temporal client, installed once before
// activity registration (SetCotProgressClient) — the same single-dial shape
// the dependency probe closes over. Nil (unit tests invoke the round runner
// directly) degrades the loop to a no-op.
var cotProgressClient client.Client

// SetCotProgressClient installs the worker's Temporal client for the
// cot-progress signal, ahead of activity registration.
func SetCotProgressClient(c client.Client) { cotProgressClient = c }

// ErrAgentUnattributed marks a jailed round refused by the attribution
// preflight: the agent keeps host-side session state the freshness faces
// read, and that state could not be snapshotted at staging — no session id
// can be guaranteed for the round and its transcript window would be
// unbounded, so per the round-attribution invariant it is rejected before
// launch instead of running unattributed. The read failure is not
// self-healing within the round (the same read backs every retry), so the
// error surfaces as-is rather than buying a fresh-session retry.
var ErrAgentUnattributed = errors.New("round attribution preflight failed")

// roundTranscriptMtime resolves the running round's own transcript stamp:
// the claimed session's transcript when one correlated (the session id is
// the attribution invariant), else the single transcript written since the
// round claimed its start — the bounded window. No claim, no correlated
// session, and no unambiguous window all report not-ok: the loop then
// advances only on the run-keyed capture, and another session's writes in
// the shared directories advance nothing.
func roundTranscriptMtime(ctx context.Context, worktree string) (time.Time, bool) {
	claim, ok := roundAttributionByID(ctx, worktree)
	if !ok {
		return time.Time{}, false
	}
	if claim.SessionID != "" {
		_, at, ok := SessionTranscriptFor(claim.Agent, worktree, claim.SessionID)
		return at, ok
	}
	_, _, at, ok := WindowTranscriptFor(claim, worktree)
	return at, ok
}

// cotProgressLoop advances the run workflow's LastActivityAt as this
// round's activity advances: every cotProgressInterval it reads the run's
// newest relay capture stamp — the round's own provider writes, keyed to
// this run's task, so a concurrent run can advance nothing here — and the
// round's OWN transcript stamp: the claimed session's file, else the single
// transcript written since the round claimed its start. The newest-wins
// transcript scan this loop once fell back to is gone: a different session
// in the same worktree must never advance this run's timestamp, and only
// attributed writes may. When the value moved past the baseline the
// workflow is signaled with the RFC3339 stamp as payload — one signal per
// advance, so bursts between two ticks land as a single stamp.
// Baseline-first: the first read never signals, so a previous round's
// stale capture or transcript cannot pull the attribute backward below the
// round-start stamp. A failed send is logged and the loop carries on — a
// lost progress stamp degrades column freshness, never the round — and
// outside a real activity context the workflow identity lookup recovers
// the SDK panic into a no-op send. Like heartbeatLoop, the loop exits when
// done closes or ctx ends.
func cotProgressLoop(ctx context.Context, worktree string, done <-chan struct{}) {
	logger := activityLogger(ctx)
	ticker := time.NewTicker(cotProgressInterval)
	defer ticker.Stop()
	baseline, _ := latestCaptureAt(ctx)
	if at, ok := roundTranscriptMtime(ctx, worktree); ok && at.After(baseline) {
		baseline = at
	}
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			mt, ok := latestCaptureAt(ctx)
			if at, tok := roundTranscriptMtime(ctx, worktree); tok && (!ok || at.After(mt)) {
				mt, ok = at, true
			}
			if !ok || !mt.After(baseline) {
				continue
			}
			baseline = mt
			if cotProgressClient == nil {
				continue
			}
			workflowID, runID := taskLogIdentity(ctx)
			if workflowID == "" {
				continue
			}
			if err := cotProgressClient.SignalWorkflow(ctx, workflowID, runID, CotProgressSignal, mt.Format(time.RFC3339)); err != nil {
				logger.Warn("cot-progress signal failed; LastActivityAt freshness degrades", "Error", err)
			}
		}
	}
}

// latestCaptureAt reads the run's newest relay capture stamp: GET
// /capture/latest for the run's task key (the scrubbed workflow id — the
// same attribution the round's synthetic key stages, which the relay
// files captures under) narrowed to this run's run id, so a concurrent
// same-id execution's capture can advance nothing here. ok is false when
// the run carries no identity, the worker staged no relay root (metrics
// off), the relay is unreachable or answers anything but a record — every
// one of those degrades the caller to the transcript mtime, never an
// error. The root reads off the worker's own environ, the boot export the
// round staging reads back (RelayPoolLivenessActivity's shape); the
// request rides the loop's ctx, so an ended round cannot leave a dial
// behind.
func latestCaptureAt(ctx context.Context) (time.Time, bool) {
	workflowID, runID := taskLogIdentity(ctx)
	if workflowID == "" {
		return time.Time{}, false
	}
	var root string
	for _, r := range []string{
		envLookup(os.Environ(), config.MetricsRelayAnthropicEnv),
		envLookup(os.Environ(), config.MetricsRelayOpenAIEnv),
	} {
		if r != "" {
			root = r
			break
		}
	}
	if root == "" {
		return time.Time{}, false
	}
	u, err := url.Parse(root)
	if err != nil || u.Host == "" {
		return time.Time{}, false
	}
	u.Path = "/capture/latest"
	u.RawQuery = "task=" + url.QueryEscape(attributionScrub.Replace(workflowID)) +
		"&run=" + url.QueryEscape(runID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return time.Time{}, false
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return time.Time{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, false
	}
	var cr metricsrelay.CapturedRound
	if json.NewDecoder(resp.Body).Decode(&cr) != nil || cr.At.IsZero() {
		return time.Time{}, false
	}
	return cr.At, true
}

// foldersMountRoot is the worktree-relative folder each granted host folder
// is mounted into inside a round's jail, named by the folder's basename so
// the paths in the opening prompt stay meaningful. A dot-folder keeps the
// worktree root visually clean (same convention as .daedalus-aider/), and it
// only ever exists as empty mountpoint dirs, which git does not see.
const foldersMountRoot = ".daedalus-folders"

// FolderMount is one granted host folder's read-write window into a round's
// jail: Source is the host absolute path, Dest the worktree-absolute
// mountpoint it appears at inside the sandbox.
type FolderMount struct {
	Source string
	Dest   string
}

// FolderMounts resolves a run's folder grants (PipelineInput.Folders) into
// the jail mount list: one read-write mount per grant, the host folder
// appearing at <worktree>/.daedalus-folders/<basename>. It revalidates every
// grant the way the CLI did at submit (exists, is a directory, not the
// filesystem root, colon-free — the path composes into ai-jail's
// --rw-map <source>:<dest> spec, and the worktree root naming Dest is not
// load-validated), so a grant that rotted between submit and the round fails
// it before spawn instead of half-mounting; identical duplicates collapse,
// and two grants sharing a basename are rejected — the second would silently
// shadow the first inside the sandbox. This is the one helper both the argv
// builder (runJailedRound) and the prompt relay (RunJailedAgentActivity)
// render from, so the paths the agent is told can never drift from the
// mounted ones.
func FolderMounts(worktreePath string, folders []string) ([]FolderMount, error) {
	if len(folders) == 0 {
		return nil, nil
	}
	var mounts []FolderMount
	seen, byBase := map[string]bool{}, map[string]bool{}
	for _, folder := range folders {
		abs, err := filepath.Abs(folder)
		if err != nil {
			return nil, fmt.Errorf("folder grant %s: %w", folder, err)
		}
		if abs == string(filepath.Separator) {
			return nil, errors.New("folder grant must not be the filesystem root")
		}
		if strings.ContainsRune(abs, ':') {
			return nil, fmt.Errorf("folder grant %s must not contain %q — it composes into the jail's --rw-map <source>:<dest> mount spec", abs, ":")
		}
		info, err := os.Stat(abs)
		if err != nil {
			return nil, fmt.Errorf("folder grant %s: %w", abs, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("folder grant %s is not a directory", abs)
		}
		if seen[abs] {
			continue
		}
		seen[abs] = true
		base := filepath.Base(abs)
		dest := filepath.Join(worktreePath, foldersMountRoot, base)
		if byBase[base] {
			return nil, fmt.Errorf("two folder grants share the basename %q — the second would shadow the first inside %s", base, foldersMountRoot)
		}
		byBase[base] = true
		if strings.ContainsRune(dest, ':') {
			return nil, fmt.Errorf("folder mountpoint %s must not contain %q — it is composed into the jail's --rw-map <source>:<dest> mount spec", dest, ":")
		}
		mounts = append(mounts, FolderMount{Source: abs, Dest: dest})
	}
	return mounts, nil
}

// folderMountNote renders the prompt paragraph mapping the run's sandbox
// mount paths to their host folders: the agent cannot see host paths, and
// the note is what makes brief-mandated bookkeeping (a shared done-index,
// retiring the brief itself) executable inside the jail. The agent's working
// directory is the worktree root, so the worktree-relative mountpoint is the
// addressable path. The note also fences the grant's role: the mounts are
// for the brief-mandated bookkeeping alone — project source belongs at the
// worktree-root target_files paths, and anything else written through these
// mounts never reaches the branch.
func folderMountNote(mounts []FolderMount) string {
	var b strings.Builder
	b.WriteString("\n\nGRANTED HOST FOLDERS — read-write mounts inside this sandbox; edits through these paths land directly on the host and never appear in this worktree's git tree. These mounts exist only for the brief-mandated bookkeeping the task names (a shared done-index, retiring the brief itself); project source belongs at the worktree-root target_files paths — anything else placed through these mounts never reaches the branch, and work delivered there is work not delivered:\n")
	for _, m := range mounts {
		fmt.Fprintf(&b, "- %s — host %s\n",
			filepath.Join(foldersMountRoot, filepath.Base(m.Source)), m.Source)
	}
	return b.String()
}

// runJailed runs one autonomous agent invocation inside an ai-jail sandbox
// rooted at the worktree, with provider failover (see providerAvailability):
// the round runs on the primary provider unless it is in a dry hold, in
// which case the fallback provider serves it, and a round that fails with
// the primary's quota exhausted is retried once on the fallback immediately
// rather than waiting out the workflow's hourly sleep. agent names the
// jailed CLI to run — a `run -cli/--cli` override, empty for the worker's
// DAEDALUS_AGENT default. agentArgs are appended to the agent's fixed
// argument set before its headless flags. The prompt travels via stdin,
// not argv: argv is visible in `ps` and per-argument size limits would make
// large review prompts (which embed the full diff) fail the run — aider is
// the one exception, bridged through a worktree temp file and
// --message-file (see runJailedRound). While
// waiting for a concurrency slot and while the agent runs, the round
// heartbeats so Temporal history shows liveness; the slot wait itself is
// bounded by slotWaitTimeout so a queued round cannot burn its whole
// StartToClose budget without the agent ever launching. Rounds run through
// runJailed are untracked — one-shot rounds like test-command discovery
// never chain conversations; chained rounds go through runJailedKind.
func runJailed(ctx context.Context, agent, worktreePath, prompt string, agentArgs ...string) (jailResult, error) {
	return runJailedKind(ctx, "", agent, worktreePath, prompt, agentArgs...)
}

// runJailedKind is runJailed for a round that belongs to a chained
// conversation: role names it (RoleDev/RoleTest/RoleDevReview/
// RoleTestReview/RoleFinalReview/RoleTriage), and the round's conversation id is
// recorded for retry resume as soon as the CLI creates its session state
// (see agentsession.go; claude, pi, opencode, and codex keep session state
// daedalus can address).
// An empty role — discovery, and every direct caller that does not chain —
// skips the tracking.
func runJailedKind(ctx context.Context, role SessionRole, agent, worktreePath, prompt string, agentArgs ...string) (jailResult, error) {
	return runJailedKindFolders(ctx, role, agent, worktreePath, prompt, nil, nil, agentArgs...)
}

// runJailedKindFolders is runJailedKind with the run's granted host folders
// (AgentRunInput.Folders); nil for every caller but the implementing agent —
// reviewer rounds carry no grants by design. (Split from runJailedKind so
// that function's and runJailedRound's existing signatures — and the tests
// pinning them — stay untouched.) extraArgs are the round's per-round argv
// flags (AgentRunInput.ExtraArgs; see runJailedRoundFolders); nil for every
// caller but the implementing agent's slim-plan round.
func runJailedKindFolders(ctx context.Context, role SessionRole, agent, worktreePath, prompt string, folders []string, extraArgs []string, agentArgs ...string) (jailResult, error) {
	env, side := selectProvider()
	if env == nil {
		return jailResult{}, fmt.Errorf("%w: primary and fallback providers are both in dry holds", ErrAPIExhausted)
	}
	res, err := runJailedRoundFolders(ctx, env, role, agent, worktreePath, prompt, folders, extraArgs, agentArgs...)
	if err == nil || !errors.Is(err, ErrAPIExhausted) {
		return res, err
	}
	logger := activityLogger(ctx)
	// The generation-artifact face joins the exhaustion family only so the
	// failover below runs — its own kind says the provider is not dry (the
	// model's turn came back broken, not the wire), and holding it here
	// would make the kind's own short re-run (workflow artifactBackoff)
	// find every provider benched and park through the hourly crawl under a
	// false exhaustion label, with the capped short retries never spent.
	// Only real exhaustion holds a provider.
	if kind, _ := apiErrorKind(err); kind != APIGenerationArtifact {
		until := markProviderDry(side, err.Error())
		logger.Info("provider api exhausted", "side", side, "dryUntil", until.Format(time.RFC3339))
	} else {
		logger.Info("provider api generation artifact; provider stays up", "side", side)
	}
	if other, otherSide := otherProviderEnv(side); other != nil {
		// Only spend the retry when the activity budget can fit another
		// full round: a fallback round truncated at the deadline would die
		// to our own context kill and masquerade as ErrAgentKilled.
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < fallbackRetryFloor {
			logger.Info("skipping fallback retry: activity budget nearly spent", "side", otherSide)
			return res, err
		}
		logger.Info("failing round over to fallback provider", "side", otherSide)
		res2, err2 := runJailedRoundFolders(ctx, other, role, agent, worktreePath, prompt, folders, extraArgs, agentArgs...)
		if err2 == nil {
			return res2, nil
		}
		if !errors.Is(err2, ErrAPIExhausted) {
			// A fallback round that died any other way (killed, slots
			// busy) must not overwrite the primary's exhaustion
			// classification: the workflow answers those differently
			// (continuation prompts, re-queues), and the fact that
			// matters downstream is that the primary is dry.
			return res, err
		}
		if kind2, _ := apiErrorKind(err2); kind2 != APIGenerationArtifact {
			until2 := markProviderDry(otherSide, err2.Error())
			logger.Info("fallback provider api exhausted too", "side", otherSide, "dryUntil", until2.Format(time.RFC3339))
		} else {
			logger.Info("fallback provider api generation artifact; provider stays up", "side", otherSide)
		}
		return res2, err2
	}
	return res, err
}

// windowPreflightReserve is the output headroom the round-start window
// preflight (windowPreflight) reserves out of the staged context window:
// the same 4096-token safety reserve the jailed agent's own max_tokens
// clamp uses — request max_tokens = window − prompt estimate − 4096,
// floored at 1 (pi-ai simple-options.js clampMaxTokensToContext; see
// config's ContextTokens sizing caveat, which documents the same
// arithmetic). A prompt above window − reserve starts the round inside
// that clamp's floor band.
const windowPreflightReserve = 4096

// ErrPromptOverWindow marks a jailed round refused before launch because
// its initial prompt cannot fit the staged context window with working
// output headroom (windowPreflight). The size is static — the same prompt
// is re-sent by every retry — so the workflow classifies it terminal (the
// prompt-overflow marker list carries this error's text) instead of
// spending its fresh-session fallback or quota heartbeats on it.
var ErrPromptOverWindow = errors.New("initial prompt exceeds the staged context window")

// windowPreflight is the round-start half of the budget preflight: refuse a
// round whose initial prompt cannot fit the staged context window minus the
// output reserve, before launch and before a concurrency slot is queued —
// a round that starts past the clamp's floor can only produce degenerate
// one-token replies (finish_reason=length), loop on re-delivered tool
// calls, and press the model host's memory, and no retry can shrink a
// static prompt. The estimate is shrink.Estimate — the biased-high
// chars/4 estimator class the served models' own prompt sizing uses — so
// the gate cannot under-count against the arithmetic that governs the wire
// budget. Gated on a configured window: the round env's ContextTokensEnv
// (read after the role overrides, so reviewer/dev sections' own windows
// are honored — the exact value every provider staging consumes); no
// staged window, no arithmetic to refuse on, gate off. Refusal, not trim:
// a round prompt is workflow-composed phase instructions — trimming it
// would corrupt the phase — and dieting task text is the submit half of
// the preflight (the slim flow's max_input_tokens gate).
// ponytail: the estimate covers only the prompt daedalus sends; a resumed
// session's transcript projection is invisible here by design — the
// api-error retry's fresh pi session (AgentRunInput.FreshRetry) is that
// bloat's fix, not this estimate.
func windowPreflight(prompt string, env []string, selected string) error {
	window, err := strconv.Atoi(strings.TrimSpace(envLookup(env, config.ContextTokensEnv)))
	if err != nil || window <= 0 {
		return nil
	}
	estimate := shrink.Estimate(prompt)
	budget := window - windowPreflightReserve
	if estimate <= budget {
		return nil
	}
	return fmt.Errorf("%w: %s round refused before launch: initial prompt ~%d tokens against the staged window arithmetic window %d - reserve %d = %d — shrink the prompt (the slim flow's max_input_tokens gates task text at submit) or raise the serving section's context_tokens",
		ErrPromptOverWindow, selected, estimate, window, windowPreflightReserve, budget)
}

// agentServingChannel names the wire an agent's rounds dial by default:
// claude is the anthropic wire's only native client; pi, codex, opencode,
// and aider speak only the openai wire (the same channel split
// config.AgentWireConflict enforces at the launch gate); hands takes
// either wire through its staged provider block, so it has no
// unconditional default — its grants derive from the staged env URLs
// alone. "" means no serving channel.
func agentServingChannel(agent string) string {
	switch agent {
	case "claude":
		return "anthropic"
	case "pi", "codex", "opencode", "aider":
		return "openai"
	}
	return ""
}

// jailEgressHosts derives the round's filtered-egress grants from the
// round env (call it after metricsRoundEnv, so relay-staged rounds
// classify correctly). Each staged base URL — anthropic, openai
// (OPENAI_API_BASE is the legacy spelling), the round's GOPROXY entries, and
// its HTTPS_PROXY — classifies three ways by its literal target. A
// loopback listener the jail can bridge (localhost / 127.0.0.1 — the
// metrics relay, an operator's local gateway) gets --forward-port <port>:
// the sandbox's own loopback is not the host's, and ai-jail denies
// loopback egress even under --allow-private-host; --forward-port exposes
// only the host's 127.0.0.1:PORT, so a loopback URL on any other address
// (127.0.0.2, ::1) targets a listener that does not exist — a strict
// target fails the round (no reachable grant exists), a best-effort one
// skips. A literal-IP target resolving private/CGNAT (RFC1918, ULA,
// 100.64/10) gets --allow-private-host — plain --allow-host denies
// private-resolving hosts, so a LAN relay deployment would silently fail
// its grant — while a public host gets plain --allow-host; hostnames
// always stay plain --allow-host (no per-round DNS classification). A
// literal link-local/metadata target (169.254/16 incl. the cloud
// metadata endpoint, fe80::/10) has no reachable grant — ai-jail denies
// it under both flags — so a strict target fails the round and a
// best-effort one skips. The agent's serving channel gets its public API
// host (api.anthropic.com for claude, api.openai.com for the openai-wire
// agents) when that channel stages no base URL — the keyless ambient
// posture and the default-authed otel path both stage none, and preset
// reliance would leave the grant absent on ai-jail versions that inject
// nothing. Duplicate grants collapse (both sections behind one relay
// stage the same listener). captureEndpoint is the resolved metrics
// capture URL metricsRoundEnv selected — claude stages it into the env
// (OTEL_EXPORTER_OTLP_METRICS_ENDPOINT) but codex rides it as argv -c
// overrides, so the env cannot carry it for every agent and the value
// passes through explicitly. Strictness follows the serving channel: a
// staged URL on the channel the agent actually dials (both, for hands,
// whose staged provider takes either family) fails the round before
// launch when it carries no usable target — a grant derived from it would
// be a guess — while the unused channel's malformed URL skips silently.
// The capture endpoint, GOPROXY, and HTTPS_PROXY are best-effort (cold
// module fetch, proxied egress, and metrics capture keep working when
// parseable, silently skipped when not — the capture endpoint is loopback
// by construction, the others are operator ambients, none a
// daedalus-staged contract), and a loopback URL without a port is
// likewise skipped when their scheme names no derivable port (a portless
// http/https loopback URL forwards its scheme-default port instead).
func jailEgressHosts(env []string, agent string, captureEndpoint string) (hosts []string, privateHosts []string, ports []int, err error) {
	var portSeen map[int]bool
	seen := map[string]bool{}
	addHost := func(h string) {
		if !seen[h] {
			seen[h] = true
			hosts = append(hosts, h)
		}
	}
	addPrivateHost := func(h string) {
		if !seen[h] {
			seen[h] = true
			privateHosts = append(privateHosts, h)
		}
	}
	addPort := func(p string) {
		n, perr := strconv.Atoi(p)
		if perr != nil || n <= 0 || portSeen[n] {
			return
		}
		if portSeen == nil {
			portSeen = map[int]bool{}
		}
		portSeen[n] = true
		ports = append(ports, n)
	}
	// grant classifies one raw URL into its argv grant; an unusable target
	// errors for strict URLs (the agent's serving channel) and skips for
	// best-effort ones.
	grant := func(raw string, name string, strict bool) error {
		if raw == "" {
			return nil
		}
		u, perr := url.Parse(raw)
		host := ""
		if perr == nil {
			host = u.Hostname()
		}
		if host == "" {
			if strict {
				return fmt.Errorf("%s %q carries no host for the jail's filtered egress", name, raw)
			}
			return nil
		}
		if host == "localhost" || host == "127.0.0.1" {
			port := u.Port()
			if port == "" {
				// A portless URL still names a concrete listener through
				// its scheme default — resolve it, or a strict round would
				// silently launch into a doomed dial. Only a scheme-less
				// or unknown-scheme URL keeps the skip (best-effort) or
				// fails loud (strict): there is no port to derive.
				switch u.Scheme {
				case "http":
					port = "80"
				case "https":
					port = "443"
				default:
					if strict {
						return fmt.Errorf("%s %q points at loopback %q with no derivable port for --forward-port", name, raw, host)
					}
					return nil
				}
			}
			addPort(port)
			return nil
		}
		if isLoopbackHost(host) {
			// A loopback address --forward-port cannot bridge (it exposes
			// only the host's 127.0.0.1): no reachable grant exists, and
			// ai-jail denies loopback egress outright.
			if strict {
				return fmt.Errorf("%s %q points at loopback address %q, which the jail cannot bridge (--forward-port exposes only the host's 127.0.0.1)", name, raw, host)
			}
			return nil
		}
		// Literal-IP targets split further: private/CGNAT addresses are
		// denied by plain --allow-host (only --allow-private-host permits
		// resolving there), while link-local/metadata addresses are denied
		// under both flags — no reachable grant exists. Hostnames stay
		// plain --allow-host: no per-round DNS classification.
		if addr, aerr := netip.ParseAddr(host); aerr == nil {
			if addr.IsPrivate() || cgnatRange.Contains(addr) {
				addPrivateHost(host)
				return nil
			}
			if addr.IsLinkLocalUnicast() {
				if strict {
					return fmt.Errorf("%s %q points at link-local address %q, which ai-jail denies under both --allow-host and --allow-private-host", name, raw, host)
				}
				return nil
			}
		}
		addHost(host)
		return nil
	}
	channel := agentServingChannel(agent)
	anthropicStrict := channel == "anthropic" || agent == "hands"
	openaiStrict := channel == "openai" || agent == "hands"
	anthropicRaw := envLookup(env, "ANTHROPIC_BASE_URL")
	if err := grant(anthropicRaw, "ANTHROPIC_BASE_URL", anthropicStrict); err != nil {
		return nil, nil, nil, err
	}
	openaiRaw := envLookup(env, "OPENAI_BASE_URL")
	if openaiRaw == "" {
		openaiRaw = envLookup(env, "OPENAI_API_BASE")
	}
	if err := grant(openaiRaw, "OPENAI base URL", openaiStrict); err != nil {
		return nil, nil, nil, err
	}
	// The serving channel's public API host rides when and only when that
	// channel carries no staged base URL: the keyless ambient posture
	// stages none, and neither does a default-authed otel round (the otel
	// path skips the relay rewrite entirely, so it gets the channel
	// default beside its capture forward-port). A staged URL — custom or
	// relay-rewritten — suppresses the default: a custom round grants its
	// own host only, a relay-staged round gets the forward-port only, no
	// provider escape hatch beside the relay. Trigger is per-channel URL
	// absence, never whole-env emptiness or credential presence.
	switch channel {
	case "anthropic":
		if anthropicRaw == "" {
			addHost("api.anthropic.com")
		}
	case "openai":
		if openaiRaw == "" {
			addHost("api.openai.com")
		}
		// The documented pi posture: a bare anthropic key reaches pi
		// through the exported env — the public base with that key — even
		// though pi never reads an anthropic base URL. When that
		// credential is staged without an anthropic URL, the round dials
		// api.anthropic.com, so the anthropic default rides beside the
		// openai one.
		if anthropicRaw == "" && anthropicCredentialStaged(env) {
			addHost("api.anthropic.com")
		}
	case "":
		// hands takes either wire through its staged provider block, whose
		// url is optional — absent means the channel's own public default,
		// the same key-alone posture as claude. Whichever channel stages a
		// credential without a URL grants that channel's public host.
		if agent == "hands" {
			if anthropicRaw == "" && anthropicCredentialStaged(env) {
				addHost("api.anthropic.com")
			}
			if openaiRaw == "" && openaiCredentialStaged(env) {
				addHost("api.openai.com")
			}
		}
	}
	// The capture endpoint classifies the same way, from the resolved
	// value metricsRoundEnv surfaced: the agent-native metrics path dials
	// it from inside the sandbox, it is the relay's loopback listener by
	// construction, and for codex it rides argv overrides the env never
	// carries — so the explicit value, not an env lookup, is the source.
	_ = grant(captureEndpoint, "metrics capture endpoint", false)
	// The slim tool relay's staged loopback URL, same classification: pi
	// and opencode staging resolve the staged base URL through it
	// (ToolRelayURLEnv) after this derivation's env lookups — metrics
	// staging may have rewritten the env's base URL to the capture relay
	// first, so the staged dial targets a listener no env URL names. The
	// worker resolved the value from its own start-time listener and
	// scrubs it from the daemon spawn, so the env is the trust boundary;
	// absent means no relay runs and the round dials the upstream
	// directly (the pre-relay posture). Best-effort like the capture
	// endpoint: a malformed value skips rather than failing rounds that
	// may not stage the relay at all (claude, codex).
	_ = grant(envLookup(env, config.ToolRelayURLEnv), "slim tool relay", false)
	// Best-effort: the go module proxy's every CSV entry that parses to a
	// usable URL (a mid-round fallthrough from the head to a later mirror
	// must not die on egress; direct/off and other non-URL segments skip)
	// and the https proxy (uppercase first, net/http's precedence — a
	// lowercase-spelled worker must not route provider dials through an
	// ungranted host). Scheme-less proxy values ("127.0.0.1:8080") parse
	// without a host and skip — an operator proxy for jailed egress must
	// carry its scheme. GOTOOLCHAIN gets nothing: a cold toolchain
	// download is rare and fails loud.
	if roundEnvCarries(env, "GOPROXY") {
		for _, seg := range strings.Split(envLookup(env, "GOPROXY"), ",") {
			_ = grant(strings.TrimSpace(seg), "GOPROXY", false)
		}
	}
	proxy := envLookup(env, "HTTPS_PROXY")
	if proxy == "" {
		proxy = envLookup(env, "https_proxy")
	}
	if proxy != "" {
		_ = grant(proxy, "HTTPS_PROXY", false)
	}
	return hosts, privateHosts, ports, nil
}

// anthropicCredentialStaged reports whether the round env carries an
// anthropic credential or model var — the staged shapes that dial the
// anthropic public base when no custom URL rides with them.
func anthropicCredentialStaged(env []string) bool {
	return roundEnvCarries(env, "ANTHROPIC_API_KEY") || roundEnvCarries(env, "ANTHROPIC_MODEL") || roundEnvCarries(env, "ANTHROPIC_DEFAULT_HAIKU_MODEL")
}

// openaiCredentialStaged is the openai-wire counterpart.
func openaiCredentialStaged(env []string) bool {
	return roundEnvCarries(env, "OPENAI_API_KEY") || roundEnvCarries(env, "OPENAI_MODEL")
}

// cgnatRange is the CGNAT block (100.64.0.0/10): netip's IsPrivate does
// not cover it, and ai-jail's --allow-host denies it alongside the
// RFC1918/ULA private ranges --allow-private-host permits.
var cgnatRange = netip.MustParsePrefix("100.64.0.0/10")

// isLoopbackHost reports whether h is a loopback address: the whole 127/8
// range and ::1 included, which a bare string comparison would miss.
// Loopback alone is not forwardable — --forward-port exposes only the
// host's 127.0.0.1 — so the caller splits the two cases.
func isLoopbackHost(h string) bool {
	if ip, err := netip.ParseAddr(h); err == nil {
		return ip.IsLoopback()
	}
	return false
}

// roundEnvAllowNames caches the sandbox spawn-gate allowlist: RoundEnvVars
// rebuilds its slice per call, and the carries/host checks below run per
// rider and per provider trigger on every round.
var roundEnvAllowNames = sync.OnceValue(config.RoundEnvVars)

// roundEnvCarries reports whether name both survives the sandbox spawn
// gate (config.RoundEnvVars) and is present with a value in the round env.
func roundEnvCarries(env []string, name string) bool {
	return envLookup(env, name) != "" && slices.Contains(roundEnvAllowNames(), name)
}

// runJailedRound is runJailedKind's single invocation against one provider's
// environment. A tracked round (non-empty role) also snapshots the CLI's
// transcript dir before spawn and records any transcript the round's
// session creates — the file on disk, not anything the round printed — so
// the conversation id is on record for retry resume within seconds of the
// session starting, before any ceiling can land.
func runJailedRound(ctx context.Context, env []string, role SessionRole, agent, worktreePath, prompt string, agentArgs ...string) (jailResult, error) {
	return runJailedRoundFolders(ctx, env, role, agent, worktreePath, prompt, nil, nil, agentArgs...)
}

// runJailedRoundFolders is runJailedRound with the run's granted host
// folders (AgentRunInput.Folders); nil mounts nothing (see
// runJailedKindFolders for the split). extraArgs are per-round argv flags
// appended behind the headless set when the resolved CLI is hands — the
// slim planner's pinned `--skip-tool-check` contract is the one consumer —
// and dropped for every other CLI, whose argv carries no such flags (see
// AgentRunInput.ExtraArgs). nil keeps the argv byte-identical.
func runJailedRoundFolders(ctx context.Context, env []string, role SessionRole, agent, worktreePath, prompt string, folders []string, extraArgs []string, agentArgs ...string) (jailResult, error) {
	// Reviewer rounds dial the config's own reviewer chain when one is
	// configured (see reviewerEnv); dev rounds dial the dev section's (see
	// devEnv); every other role keeps the serving provider's environment
	// untouched. Both applied before anything reads the round env — pi's
	// provider staging included.
	env = reviewerEnv(env, role)
	env = devEnv(env, role)
	// The slim-plan round (RoleDev, pinned --skip-tool-check) consults
	// slim.planner on the chain slim.planner → provider (serving).
	for _, a := range extraArgs {
		if a == "--skip-tool-check" {
			env = plannerEnv(env, role)
			break
		}
	}
	// The wire-level thinking knob resolves per role into the round env
	// (see wireThinkingEnv), before any staging reads it.
	env = wireThinkingEnv(env, role)
	// The CLI resolve is hoisted above the metrics staging: the staging
	// selector dispatches on the resolved binary (claude/codex stage the
	// agent-native OTLP path when metrics is on and the binary is new
	// enough — see metricsRoundEnv).
	selected, headless, _, cliErr := jailedAgentCLI(agent)
	if cliErr != nil {
		return jailResult{}, cliErr
	}
	// Metrics staging: select the round's capture path and stage it — the
	// agent-native OTLP path (otelArgs carries codex's -c overrides for
	// the argv build below) or the metrics daemon's relay (staged path
	// prefix, synthetic attribution key on keyed rounds). A no-op when the
	// relay vars are absent — metrics disabled, or an endpoint override
	// removed them upstream (see metricsRoundEnv). The staging runs above
	// the slot wait (see the derivation block there).
	// opencode, codex, and hands resumed rounds arrive with the whole
	// post-`--` argv precomposed (agentResumeArgs — their resume tokens
	// follow the subcommand, which replaces or nests under the fresh
	// round's head, so the fixed headless set is already embedded); appending
	// the fixed set behind it would repeat it. For opencode and codex the
	// fixed list is empty, and for hands it is the format flags the composed
	// argv carries — so a non-empty caller list for exactly those three CLIs
	// is always such a precomposed round — while a fresh or one-shot round
	// (no caller args) takes the fixed set as usual.
	if len(agentArgs) > 0 && (selected == "opencode" || selected == "codex" || selected == "hands") {
		headless = nil
	}
	// pi-served implementing rounds carry a small-model edit-discipline
	// guardrail (self-hosted models otherwise retry failing edits without
	// re-reading; wa-termo 2026-09-29). Gated to pi and the edit-carrying
	// roles — reviewer rounds do not edit — so every flagship prompt stays
	// byte-identical. Appended per invocation, so a provider-failover retry
	// (which re-enters with the original prompt) is not double-prefixed.
	if selected == "pi" && !reviewRole(role) {
		prompt += piEditGuardrail
	}
	// Round-start window preflight (see windowPreflight): the prompt is
	// final here — the role overrides and the pi guardrail above have
	// landed, and everything the callers append (folders note, aider
	// staging) rides on the prompt that arrived — so the estimate is the
	// launch estimate. Firing before the slot wait keeps a doomed round
	// from queueing for a concurrency slot it can never use.
	if err := windowPreflight(prompt, env, selected); err != nil {
		return jailResult{}, err
	}
	// Metrics staging and the egress derivation hoist above the slot wait
	// alongside the window preflight: both read only the round env (and
	// the resolved CLI), and a round doomed by a broken egress target must
	// fail before queueing for a concurrency slot it can never use — the
	// same rationale windowPreflight's comment carries. otelArgs carries
	// codex's -c overrides for the argv build below.
	env, otelArgs, captureEndpoint := metricsRoundEnv(ctx, env, role, selected)
	hosts, privateHosts, ports, egressErr := jailEgressHosts(env, selected, captureEndpoint)
	if egressErr != nil {
		return jailResult{}, egressErr
	}
	lim := agentLimiter()
	hbDone := make(chan struct{})
	defer close(hbDone)
	go heartbeatLoop(ctx, hbDone)
	// claude, pi, and codex write host-side transcripts the run's
	// LastActivityAt column follows mid-round (see cotProgressLoop); aider,
	// opencode, and hands keep nothing stat-able and leave the boundary
	// stamps. Shares hbDone so the loop dies with the round.
	if selected == "claude" || selected == "pi" || selected == "codex" {
		go cotProgressLoop(ctx, worktreePath, hbDone)
	}
	wait := time.NewTimer(slotWaitTimeout)
	defer wait.Stop()
	agentWaiters.Add(1)
	select {
	case lim <- struct{}{}:
		agentWaiters.Add(-1)
		defer func() { <-lim }()
	case <-wait.C:
		agentWaiters.Add(-1)
		return jailResult{}, fmt.Errorf("%w: no slot freed within %s", ErrAgentSlotsBusy, slotWaitTimeout)
	case <-ctx.Done():
		agentWaiters.Add(-1)
		return jailResult{}, fmt.Errorf("agent slot: %w", ctx.Err())
	}
	// --no-save-config keeps ai-jail 2.x from persisting the composed grants
	// into a .ai-jail spec: daedalus supplies every grant on this argv each
	// round, so a written spec is pure churn — the raw material of the
	// duplicate-regrowth class and the round4-era in-diff .ai-jail hunks
	// (probe-verified 2026-10-09 on 2.8.1: with the flag, no .ai-jail is
	// written at all).
	args := []string{"--worktree", "--no-save-config"}
	// Filtered egress replaces the old hardcoded --network: ai-jail 3.x
	// makes --network unrestricted and mutually exclusive with
	// --allow-host, and its harness presets inject --allow-host
	// api.anthropic.com on their own — an argv conflict that killed every
	// jailed round at execve. The grants derive above the slot wait (see
	// jailEgressHosts there) from the round env — the per-attempt product
	// of provider failover and metrics staging — so a failover swap of
	// ANTHROPIC_BASE_URL re-derives the grant.
	for _, h := range hosts {
		args = append(args, "--allow-host", h)
	}
	// Literal private/CGNAT targets (a LAN relay deployment) need the
	// private-resolving variant: plain --allow-host denies them.
	for _, h := range privateHosts {
		args = append(args, "--allow-private-host", h)
	}
	for _, p := range ports {
		args = append(args, "--forward-port", strconv.Itoa(p))
	}
	// Env riders (--env NAME copies the value from this invocation env):
	// ai-jail's default passthrough strips every variable without an
	// explicit rider — provider keys and base URLs, the otel capture set,
	// claude's token knobs, the proxy and go-fetch ambients — so every
	// member of the spawn gate's vouch list present in the round env
	// rides. RoundEnvVars is complete by construction: a var that reaches
	// the invocation env is one the gate already vouched for, and one an
	// ambient worker-env stray outside the list can never enter (the
	// gate-cached lookup below never names it). Gated on presence, so the
	// argv stays byte-identical when a var is unstaged.
	for _, name := range roundEnvAllowNames() {
		if envLookup(env, name) != "" {
			args = append(args, "--env", name)
		}
	}
	// Mask the worktree's .claude/settings*.json: Claude Code applies a
	// repo-committed settings file's env block over process env — a stale
	// ANTHROPIC_AUTH_TOKEN there authenticated every jailed round as the
	// repo's dead credential and 429'd regardless of provider failover
	// (c360 post-mortem, 2026-09-24). Masking (empty file) rather than
	// unmounting keeps Claude's settings loader happy, and the permission
	// allowlists those files carry are moot inside the jail, where the
	// headless flags pre-approve everything. The mask is imposed here, in
	// the invoker's argv: a repo-controlled .ai-jail file sits on the wrong
	// side of the trust boundary (ai-jail writes it into the worktree).
	// Relative masks resolve against the worktree root the way the
	// --worktree default masks do (same resolution the probed .env default
	// uses). Other jailed agents ignore .claude/, so the masks are
	// unconditional. ponytail: appended-mask resolution itself is unprobed
	// on this host (no ai-jail binary here) — confirm once against a real
	// jail if a repo settings file is ever seen reaching a round.
	// Mask the user-level ~/.claude/settings.json too: the jail's
	// home-dotdir passthrough mounts it, and Claude Code applies a settings
	// file's env block over process env — the exact precedence the
	// worktree masks above guard against — so the operator's own
	// ANTHROPIC_BASE_URL/API_KEY/MODEL there override AgentEnv's injected
	// values and every jailed claude round dials the operator's config
	// instead of the worker's — the live failure that motivated this mask
	// (2026-10-05). It
	// also removes the AUTH_TOKEN trap: claude prefers
	// ANTHROPIC_AUTH_TOKEN over ANTHROPIC_API_KEY when both are set, and
	// operator home files typically carry the former while daedalus only
	// ever injects the latter. Masking (not unmounting) keeps the settings
	// loader happy, and the rest of ~/.claude — session state, the
	// transcripts the watcher reads — stays mounted. Other jailed agents
	// ignore .claude/, so this mask is unconditional like the worktree
	// ones. ponytail: an absolute mask outside the worktree root is
	// probe-owed on the same real-jail pass as the appended masks above,
	// as is --mask's tolerance for a home path that does not exist.
	home, err := os.UserHomeDir()
	if err != nil {
		return jailResult{}, fmt.Errorf("resolve home directory: %w", err)
	}
	args = append(args, "--mask", ".claude/settings.json",
		"--mask", ".claude/settings.local.json",
		"--mask", filepath.Join(home, ".claude", "settings.json"))
	// ai-jail has no aider preset: its generic passthrough blank-slates
	// /home/hugo, where aider's entire uv-tools install lives, so the round
	// would die at execve before aider's own code runs (wa-termo
	// 2026-09-24). Map the install in before launch — a resolution failure
	// names the missing path instead of starting a doomed round.
	if selected == "aider" {
		mounts, err := aiderJailMounts()
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
	}
	// ai-jail has no codex preset: its agent-state dirs bridge ~/.claude
	// and ~/.pi, not ~/.codex — map the state dir in read-write before
	// launch (codexJailMounts), or the round can neither authenticate nor
	// record the session a retry would resume. CODEX_HOME rides the generic
	// vouched-env rider loop (the mount follows the var host-side, so the
	// jailed codex must resolve the same dir — without it the child falls
	// back to $HOME/.codex and misses the mounted state entirely).
	if selected == "codex" {
		mounts, err := codexJailMounts()
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
		// The mounted codex config's own MCP servers (ai-memory on this
		// host) ride loopback URLs the sandbox cannot reach — ai-jail
		// denies loopback egress, and jailEgressHosts derives grants only
		// from the staged provider/proxy/metrics URLs. Forward exactly the
		// loopback ports the worker resolved at start (codexMCPPortsFromEnv
		// — runWorker read the config once through CodexMCPPorts and
		// exported the set as DAEDALUS_CODEX_MCP_PORTS), never a hardcoded
		// or ambient one: the MCP transport stays codex's own configured
		// dependency, and a failure of it classifies as the integration
		// face (ErrAgentIntegration below), never as provider exhaustion.
		// The indirection is the trust boundary: the config file is mounted
		// read-write (codexJailMounts), so a fresh read here would let one
		// compromised round arm its own host-loopback forwards for every
		// later round — durably, the file outliving the run — by writing a
		// single [mcp_servers.*] url line into it; the env travels worker →
		// round and never back, so the set a round launches with is fixed
		// by the worker's start-time resolution. Absent means no forwards,
		// and a malformed value fails the round — never a silent
		// half-policy. Already-forwarded ports (a staged URL on the same
		// listener) are skipped — one grant per port.
		mcpPorts, err := codexMCPPortsFromEnv()
		if err != nil {
			return jailResult{}, err
		}
		for _, p := range mcpPorts {
			if !slices.Contains(ports, p) {
				args = append(args, "--forward-port", strconv.Itoa(p))
			}
		}
	}
	// pi's preset bridge is gone by default: ai-jail 3.x defaults
	// agent-state mounting off (--agent-state/--no-agent-state, help text
	// "fresh known-harness profiles: off until approved"), so the launcher
	// dies at execve — inside the jail it cannot read the path below, and
	// pi's own code never runs (arete-litestream-secret 2026-11-26, runs
	// 01a21987/01a21ac0 on ai-jail 3.4.0: "cannot open
	// /home/hugo/.local/bin/../../.pi/agent/install/current-version: No
	// such file", both rounds failed ~60ms in). Map the whole ~/.pi tree
	// in read-write before launch (piJailMounts — the per-agent mount
	// workaround every other jailed agent already carries; pi was the last
	// one trusting the preset). A resolution failure carries
	// ErrAgentIntegration: a broken local integration, never provider
	// exhaustion.
	if selected == "pi" {
		mounts, err := piJailMounts()
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
	}
	// Same for opencode: its session database (and auth.json) lives under
	// the data home (opencodeJailMounts), and an operator-set
	// XDG_DATA_HOME reaches the child through the generic vouched-env
	// rider loop — or it would resolve a different root than the one
	// mounted.
	if selected == "opencode" {
		mounts, err := opencodeJailMounts()
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
	}
	// Same for hands: ai-jail's agent-state dirs bridge ~/.claude and ~/.pi,
	// not ~/.config/hands — and the provider config the child reads must be
	// the staged per-worktree one, never an ambient host config. The scratch
	// dir (stageHandsProvider writes into it below) mounts read-write onto
	// the real path, so the child reads the staged provider and its session
	// store lands back in the scratch — per-worktree resume state that
	// survives a worker restart and stays out of git (see handsJailMounts).
	// hands carries the generic vouched-env riders like every agent; unlike
	// every other agent no builder --env beyond them exists — its whole
	// provider bridge is the staged file.
	if selected == "hands" {
		mounts, err := handsJailMounts(worktreePath)
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
	}
	// The jailed ai-memory option (config ai_memory, exported as the
	// resolved state dir): mounted for every agent when armed — memory is
	// an agent-agnostic capability of the shared launcher, not an agent
	// branch, and this block is the one place every supported CLI's jail
	// argv passes through. aiMemoryJailMounts maps the installed
	// ai-memory command and its state dir; the command interface is the
	// only supported transport (never the MCP HTTP server, never a
	// forwarded port for it), and a resolution failure fails the round
	// before launch with the path named, never a silently memory-less
	// round. Off, the env var is absent and the args stay byte-identical.
	if stateDir := os.Getenv(config.AIMemoryStateEnv); stateDir != "" {
		mounts, err := aiMemoryJailMounts(stateDir)
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, mounts...)
	}
	// The config's openai section is dead config for an unbridged opencode
	// round — no flag, no staging, the round dials whatever the host's own
	// opencode.json holds (verified live 2026-10-06: an openai-section round
	// dialed the host's hand-configured zai provider). stageOpencodeProvider
	// stages the round-scoped config file into the worktree scratch dir and
	// returns the path to expose through OPENCODE_CONFIG, which is not in
	// ai-jail's default env allowlist: it rides the round env plus the --env
	// passthrough (the CODEX_HOME pattern). The -m flag selecting the staged
	// provider is held for the post-headless append below — it belongs to
	// the run subcommand, like codex's overrides to exec. With no openai
	// exports nothing is staged, no var is set, and the argv stays
	// byte-identical to the unbridged shape.
	var opencodeModelArgs []string
	if selected == "opencode" {
		cfgPath, modelArgs, err := stageOpencodeProvider(env, worktreePath)
		if err != nil {
			return jailResult{}, err
		}
		if cfgPath != "" {
			env = setEnvVar(env, "OPENCODE_CONFIG", cfgPath)
			args = append(args, "--env", "OPENCODE_CONFIG")
			opencodeModelArgs = modelArgs
		}
	}
	// hands reads no provider env var at all — no flag, no env channel
	// (probe-verified against the installed binary): its whole provider
	// bridge is the staged config file, which handsJailMounts maps in above.
	// Staged from the round env as the failover/metrics steps at the top of
	// this function resolved it (a relay-on round stages the relay's URL —
	// pure staging, no relay change). A half-specified section fails the
	// round here, before launch (the stagePiProvider posture). No argv
	// contribution — the file is the whole bridge.
	if selected == "hands" {
		if err := stageHandsProvider(env, worktreePath); err != nil {
			return jailResult{}, err
		}
	}
	// The bug-file mirror (bug_filing.mirror), mounted read-write into the
	// round's sandbox at the worktree-relative bug dir when configured: the
	// agent writes through the familiar worktree-relative path and the
	// writes are bind-mounted straight onto the host dir — the real
	// worktree never holds the files, so host-side git status stays clean
	// and the branch copies nothing. Both envs are exported together at
	// worker startup iff filing is enabled and a mirror configured; either
	// absent means off and the args stay byte-identical to the unmounted
	// shape. The mirror is an accepted operator trade (mirror-mapping task,
	// 2026-09-28): it hands the jailed agent a read-write window onto a
	// host path, steerable by repo content — the operator chooses the path.
	// Fail-fast by construction: the mountpoint is created host-side before
	// spawn (an empty dir is invisible to git) and an unusable mirror fails
	// the round here, because a round that ran unmounted would write bug
	// files into the real worktree and stage them into the branch — the
	// exact pollution the mirror exists to prevent. ai-jail itself failing
	// the mount (rejected flag, bwrap error) exits nonzero before the agent
	// runs, which the wait below already surfaces as a failed round; there
	// is no proceed-unmounted path. The spec's SOURCE:DEST split is kept
	// unambiguous: ResolveMirror rejects a colon in the mirror and
	// config.validate rejects one in dir while a mirror is configured —
	// but the worktree root is not load-validated (task_queue names it),
	// so the block below checks the composed DEST itself.
	// ponytail: assembled here but never
	// probed against a real ai-jail — this sandbox has no binary; that
	// --rw-map nests inside the --worktree rw mount, tolerates the argument
	// ordering, and leaves the per-agent masks (pi auth, aider venv,
	// .claude/settings*) unaffected is verified only against the host-side
	// `ai-jail --help` of 2026-09-28. Probe per preset (claude first) on
	// the first live host.
	if bugDir, mirror := os.Getenv(config.BugDirEnv), os.Getenv(config.BugMirrorEnv); bugDir != "" && mirror != "" {
		if err := os.MkdirAll(mirror, 0o755); err != nil {
			return jailResult{}, fmt.Errorf("prepare bug mirror dir %s: %w", mirror, err)
		}
		dest := filepath.Join(worktreePath, bugDir)
		// The load gates keep mirror and dir colon-free, but the worktree
		// root is not load-validated (task_queue names it, and only
		// emptiness and the -test suffix are checked) — so the composed
		// DEST is checked here, fail-fast like the rest of the block.
		if strings.ContainsRune(dest, ':') {
			return jailResult{}, fmt.Errorf("bug dir mountpoint %s must not contain %q — it is composed into the jail's --rw-map <mirror>:<dir> mount spec", dest, ":")
		}
		if err := os.MkdirAll(dest, 0o755); err != nil {
			return jailResult{}, fmt.Errorf("prepare bug dir mountpoint %s: %w", dest, err)
		}
		args = append(args, "--rw-map", mirror+":"+dest)
	}
	// Granted host folders (AgentRunInput.Folders, `run -folder/--folder`
	// plus the -f task file's folder): one read-write mount per grant under
	// <worktree>/.daedalus-folders/<basename>, so a jailed round can reach
	// operator-chosen host folders — the task-brief bookkeeping (a shared
	// done-index, retiring the brief itself) that the worktree-only jail
	// makes unsatisfiable. Same accepted operator trade as the bug mirror
	// above: a read-write window onto a host path, chosen by the operator's
	// own argv and validated at submit. Fail-fast like the mirror: the
	// mountpoints are created host-side before spawn (an empty dir is
	// invisible to git) and an unusable grant fails the round here — a round
	// that ran unmounted would write the bookkeeping into the real worktree
	// and stage it into the branch. ai-jail itself failing the mount exits
	// nonzero before the agent runs, which the wait below already surfaces
	// as a failed round; there is no proceed-unmounted path.
	// ponytail: the repeated --rw-map form below is assembled but never
	// probed against a real ai-jail (no binary in this sandbox) — pin the
	// accepted argv shape on the first live probe, alongside the mirror
	// block's own.
	mounts, ferr := FolderMounts(worktreePath, folders)
	if ferr != nil {
		return jailResult{}, ferr
	}
	for _, m := range mounts {
		if err := os.MkdirAll(m.Dest, 0o755); err != nil {
			return jailResult{}, fmt.Errorf("prepare folder mountpoint %s: %w", m.Dest, err)
		}
		args = append(args, "--rw-map", m.Source+":"+m.Dest)
	}
	// "--" ends ai-jail's own flags: everything after it is the jailed
	// command, verbatim — otherwise ai-jail rejects child flags that
	// resemble its own (e.g. claude's --verbose) as misplaced.
	args = append(args, "--", selected)
	args = append(args, agentArgs...)
	// pi ignores the base-URL env vars entirely (only OPENAI_API_KEY reaches
	// its built-in openai provider — the 401-to-api.openai.com of
	// 2026-09-26), so a pi round served by the openai section needs the
	// section bridged into pi's own provider config: stagePiProvider stages
	// a round-unique entry into the host's ~/.pi/agent/models.json
	// (rw-mounted via piJailMounts) and returns the --model flag
	// selecting it, so a concurrent round — another worker on this host, or
	// another run in this worker — stages and reads its own entry, never
	// this one's (the 2026-10-10 wa-termo/bb-eloparse cross-read). The
	// cleanup drops the entry at the round's end, when nothing can read it
	// anymore; a failed cleanup is logged, never surfaced as a round
	// failure — the round already ran, and the leftover is inert (selected
	// by no --model). The
	// cleanup rides even an error return: a staging that fails after the
	// entry landed (the timeout merge) must not leak it into a round that
	// never launches. Failover rides the same bridge only for openai-type
	// fallbacks — an anthropic-type fallback has no pi channel at all (pi
	// reads no ANTHROPIC_BASE_URL), so the round stays pinned to the
	// primary's staged entry (see
	// backlog/bugs/pi-anthropic-fallback-unserveable.md).
	if selected == "pi" {
		modelArgs, dropStaged, err := stagePiProvider(env)
		if dropStaged != nil {
			defer func() {
				if err := dropStaged(); err != nil {
					activityLogger(ctx).Info("pi provider entry left staged in models.json", "err", err)
				}
			}()
		}
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, modelArgs...)
	}
	// aider takes its prompt via --message-file, not stdin — it has no
	// read-the-prompt-from-stdin mode (--message-file - is undocumented),
	// and --message would put the prompt in argv, visible in `ps` and
	// bounded by per-argument size limits, both of which the stdin
	// transport exists to avoid. The prompt lives under .daedalus-aider/
	// (next to aider's chat/input history), which excludeAiderArtifacts
	// keeps out of git's sight — so a hard host kill that orphans the
	// file cannot leak the prompt (for reviewer rounds, the entire diff)
	// into a review diff or a preserved branch via add -A/-N -A.
	if selected == "aider" {
		if err := excludeAiderArtifacts(worktreePath); err != nil {
			return jailResult{}, fmt.Errorf("prepare aider scratch dir: %w", err)
		}
		f, err := os.CreateTemp(filepath.Join(worktreePath, ".daedalus-aider"), "prompt-*.md")
		if err != nil {
			return jailResult{}, fmt.Errorf("stage aider prompt file: %w", err)
		}
		if _, err := f.WriteString(prompt); err != nil {
			f.Close()
			os.Remove(f.Name())
			return jailResult{}, fmt.Errorf("stage aider prompt file: %w", err)
		}
		f.Close()
		defer os.Remove(f.Name())
		args = append(args, "--message-file", f.Name())
		// Model wiring (openai section only — the anthropic half is a
		// follow-up pending a probe of which env var the installed
		// litellm's anthropic provider honors). The argv flag, not the
		// exported OPENAI_MODEL env var, selects aider's model — aider
		// ignores that var — and the openai/ prefix is what makes aider's
		// litellm layer dial the custom base URL instead of api.openai.com,
		// so neither half of the flag is redundant. When no openai section
		// is configured, no flag and no extra exports: aider's own default.
		if model := envLookup(env, "OPENAI_MODEL"); model != "" {
			prefixed := "openai/" + model
			// The configured context window (anthropic.context_tokens) rides
			// the same export claude reads; here it replaces the staged
			// metadata's input side. The completion cap below has its own
			// knob (anthropic.max_output_tokens, same channel) — the window
			// says nothing about output size.
			in := aiderMaxInputTokens
			if n, err := strconv.Atoi(envLookup(env, config.ContextTokensEnv)); err == nil && n > 0 {
				in = n
			}
			out := aiderMaxOutputTokens
			if n, err := strconv.Atoi(envLookup(env, config.MaxOutputTokensEnv)); err == nil && n > 0 {
				out = n
			}
			if err := stageAiderModelFiles(worktreePath, prefixed, in, out, samplerFromEnv(env)); err != nil {
				return jailResult{}, fmt.Errorf("stage aider model files: %w", err)
			}
			args = append(args, "--model", prefixed,
				"--model-metadata-file", aiderModelMetadataArg,
				"--model-settings-file", aiderModelSettingsArg)
			// OPENAI_API_BASE rides the same value as OPENAI_BASE_URL:
			// litellm versions disagree on which var they honor. AgentEnv
			// exports both; this bridges failover and ambient environments.
			if base := envLookup(env, "OPENAI_BASE_URL"); base != "" {
				env = setEnvVar(env, "OPENAI_API_BASE", base)
			}
		}
	}
	args = append(args, headless...)
	// Per-round argv extras (AgentRunInput.ExtraArgs) land behind the
	// headless set, and for hands only — the resolved CLI is known here
	// (DAEDALUS_AGENT included), so a run without a -cli override still
	// reaches its hands contract. Every other CLI drops them: the flags are
	// hands's own (`--skip-tool-check`), and an unknown flag would kill the
	// round at execve. Resumed hands rounds keep the precomposed
	// `hands resume` argv alone (the caller passes no extras for those),
	// so this append fires on the fresh `hands round` shape — the surface
	// the pinned contract was verified on.
	if selected == "hands" {
		args = append(args, extraArgs...)
	}
	// The slim sampler knobs stage as repeatable `--sampler k=v` flags on
	// the fresh `hands round` shape — the subcommand the flags belong to
	// (ruling D1's transport) — rendered by slimSamplerFlags from the
	// resolved set the worker installed: the slim defaults under the
	// config's own per-knob overrides, armed by slim.enabled alone. A
	// non-slim worker installs nothing and the argv stays byte-identical,
	// as it does for every non-hands agent. A resumed round is the
	// precomposed `hands resume` argv (agentResumeArgs), whose flag surface
	// is not the receiver this contract was verified against — the flags
	// skip it, so a resumed round keeps the serving defaults where the
	// fresh shape overrides them. ponytail: `hands resume`'s --sampler
	// tolerance is unpinned; extend the staging to resumed rounds once that
	// surface is verified, not before.
	if selected == "hands" && len(agentArgs) == 0 {
		args = append(args, slimSamplerFlags()...)
	}
	// codex reads no provider env var natively, so an openai-served codex
	// round is bridged per invocation: stageCodexProvider returns the -c
	// overrides selecting the staged provider and -m the model, layered
	// over the host config the jail maps in (codexJailMounts) without
	// rewriting it. Appended after the headless set — the overrides must
	// follow the exec subcommand (their flags are defined there), in both
	// this fresh shape and the precomposed resumed shape (headless nil).
	// An anthropic-section round has no codex channel (see jailedAgentCLI)
	// — the anthropic env simply stages nothing, and the round dials
	// whatever the host's ~/.codex/config.toml says.
	if selected == "codex" {
		modelArgs, err := stageCodexProvider(env)
		if err != nil {
			return jailResult{}, err
		}
		args = append(args, modelArgs...)
		// The otel staging's -c overrides ride the same post-exec slot
		// (empty unless metricsRoundEnv selected the OTLP path for this
		// round), layered over the host config like the provider bridge.
		args = append(args, otelArgs...)
	}
	// opencode's -m flag selecting the staged provider (stageOpencodeProvider
	// above held it), appended after the headless set where the run
	// subcommand defines it — the same slot codex's overrides take, in both
	// the fresh shape and the precomposed resumed shape (headless nil, so
	// -m follows the run -s tokens). Empty for an unbridged round.
	if selected == "opencode" {
		args = append(args, opencodeModelArgs...)
	}
	// pi's thinking follows the config: an explicit thinking: false is
	// exported as DAEDALUS_THINKING=off at worker startup. The builder
	// translates that one signal to each agent's own off lever here —
	// per-agent mapping of a single agnostic config knob, with agents
	// without a lever staying silent: pi gains `--thinking off`; aider
	// gains `--thinking-tokens 0` (argv, like --model — its --help
	// documents that 0 disables); claude's round env gains
	// MAX_THINKING_TOKENS=0 (verified in binary 2.1.283's own code: 0
	// selects {type:"disabled"}). opencode has no verified off lever and
	// ignores the setting. The flags are appended here rather
	// than in jailedAgentCLI so discovery and every other caller of that
	// function stay flag-blind.
	if os.Getenv("DAEDALUS_THINKING") == "off" {
		switch selected {
		case "pi":
			args = append(args, "--thinking", "off")
		case "aider":
			args = append(args, "--thinking-tokens", "0")
		case "claude":
			env = setEnvVar(env, "MAX_THINKING_TOKENS", "0")
		}
	}
	// The configured completion cap (anthropic.max_output_tokens, riding
	// the round env on MaxOutputTokensEnv) has a native claude lever too:
	// CLAUDE_CODE_MAX_OUTPUT_TOKENS — the var claude 2.1.283's own error
	// text names for its request-level max_tokens override (probe-verified
	// in the installed binary; the earlier "no lever" claim in this file's
	// history was a missed strings hit). The aider staging reads
	// MaxOutputTokensEnv directly and agents without a route ignore the
	// knob, per the agnostic rule.
	if selected == "claude" {
		if v := envLookup(env, config.MaxOutputTokensEnv); v != "" {
			env = setEnvVar(env, "CLAUDE_CODE_MAX_OUTPUT_TOKENS", v)
		}
	}
	// The stream toggle (stream: true/false → DAEDALUS_STREAM=on/off at
	// worker startup) translates to each agent's own streaming lever:
	// aider gains --stream/--no-stream, its documented option pair
	// (unprobed on this host — no aider binary; same verification class as
	// --thinking-tokens). The other agents have no verified streaming
	// lever and ignore the setting, per the agnostic rule. The values are
	// matched strictly, like DAEDALUS_THINKING above — an ambient
	// garbage value is ignored, never silently read as an explicit off.
	if selected == "aider" {
		switch os.Getenv("DAEDALUS_STREAM") {
		case "on":
			args = append(args, "--stream")
		case "off":
			args = append(args, "--no-stream")
		}
	}
	cmd := exec.CommandContext(ctx, "ai-jail", args...)
	setProcessGroup(cmd)
	defer killGroup(cmd)
	cmd.Dir = worktreePath
	// env opens as the provider settings the worker exported from
	// config.yaml (primary, or the fallback overrides for a failover
	// round) on top of the worker's inherited environment, and every
	// staging step above reads its inputs from that passthrough. Under
	// slim mode, jailed aider rounds pin aider's weak/editor wires to the
	// effective AIDER_MODEL — without it those wires silently dial a cloud
	// default, i.e. a self-hosted deployment making surprise paid-API
	// calls (see slimAiderEnv). The allow-list gate is the passthrough's
	// last stop before the spawn: only config.RoundEnvVars reaches the
	// sandbox, so the worker's other families — an unselected provider's
	// key, the control knobs, the metrics registration token — stop here
	// instead of riding into every round.
	if selected == "aider" {
		env = slimAiderEnv(env)
	}
	env = roundEnvAllowlist(env)
	cmd.Env = env
	cmd.Stdin = strings.NewReader(prompt)

	// Session tracking snapshot: the session state the CLI already holds
	// for this worktree, taken before spawn so the round's own session is
	// the new one (claude: its transcript dir; pi: its per-worktree session
	// dir; codex: its rollout tree, arbitrated per worktree by the
	// recorded cwd; opencode: its session database, listed by shelling out
	// — aider creates nothing the watcher would find, and hands's id rides
	// its own stdout stream, so neither has a face to snapshot). The
	// snapshot is taken for every round now, chained or one-shot: the
	// round's ownership claim (claimRound) needs the same session-face
	// scan the resume tracking needs, and the one-shot's empty role only
	// keeps the per-role resume record out (the record funcs gate on the
	// role), never the claim.
	//
	// The attribution preflight: a transcript-writing agent whose session
	// face cannot be read cannot guarantee its round a session id — and
	// with no bounded transcript window either, the freshness faces could
	// only ever misattribute — so the round is refused before launch
	// (ErrAgentUnattributed). opencode is exempt by construction: it keeps
	// no stat-able transcript at all, so there is no source a failed list
	// could leave unattributed — its faces degrade to the status line (or
	// the run-keyed capture) instead.
	var known map[string]bool
	idsFn, recordFn, watchFn := transcriptIDs, recordNewTranscript, watchTranscripts
	switch selected {
	case "pi":
		idsFn, recordFn, watchFn = piTranscriptIDs, recordNewPiTranscript, watchPiTranscripts
	case "opencode":
		idsFn, recordFn, watchFn = opencodeTranscriptIDs, recordNewOpencodeTranscript, watchOpencodeTranscripts
	case "codex":
		idsFn, recordFn, watchFn = codexTranscriptIDs, recordNewCodexTranscript, watchCodexTranscripts
	case "hands", "aider":
		idsFn, recordFn, watchFn = nil, nil, nil
	}
	if idsFn != nil {
		ids, ok := idsFn(worktreePath)
		if !ok && selected != "opencode" {
			return jailResult{}, fmt.Errorf("%w: %s round refused before launch: %s keeps session state this worktree's freshness faces read, and it could not be snapshotted — no session id can be guaranteed and the transcript window would be unbounded; fix the agent state dir's readability or pick another agent",
				ErrAgentUnattributed, selected, selected)
		}
		if ok {
			known = ids
		}
	}
	// The ownership claim rides the snapshot: the round's unique id, run,
	// agent, role, and launch instant, persisted before spawn so every
	// freshness face can attribute the round's transcript (see
	// RoundAttribution). The capture itself is the session state on disk —
	// not anything the round printed: pi's json output carries the session
	// id from its first line, but nothing a jailed round prints may decide
	// anything (see the ErrAgentKilled wrap note below).
	claimRound(ctx, worktreePath, selected, role, "")
	var stdout, stderr bytes.Buffer
	// pi rounds tee their stream through the loop watcher: the buffer keeps
	// its collection role, and the watcher reads the same bytes as they
	// flow — pi's json stream carries every tool call — killing the round
	// once toolLoopThreshold consecutive calls are identical (the
	// degenerate livelock: every call succeeds, so nothing but the budget
	// would ever end it; see ErrAgentLoop). hands rounds tee their stream
	// through the cot watcher the same way (no kill): its json stream
	// carries the conversation id and every prose turn, mirrored
	// relay-independent into the hands sessions dir (HandsSessionsDir) so
	// the freshness faces can attribute and serve the round mid-flight
	// with the metrics relay off. Other agents have no structured
	// stream face here and run unwrapped.
	var loopWatch *piToolLoopWatcher
	var handsWatch *handsCotWatcher
	if selected == "pi" {
		loopWatch = &piToolLoopWatcher{kill: func() { killGroup(cmd) }}
		cmd.Stdout = io.MultiWriter(&stdout, loopWatch)
	} else if selected == "hands" {
		handsWatch = &handsCotWatcher{
			worktree: worktreePath,
			claim:    func(id string) { recordClaimSession(ctx, worktreePath, id) },
		}
		cmd.Stdout = io.MultiWriter(&stdout, handsWatch)
	} else {
		cmd.Stdout = &stdout
	}
	cmd.Stderr = &stderr
	start := time.Now()
	logger := activityLogger(ctx)
	if err := cmd.Start(); err != nil {
		return jailResult{}, fmt.Errorf("%w: %w", errAgentStart, err)
	}
	// Light polling until the round's transcript appears; the final sweep
	// after Wait covers a transcript landing inside the last tick.
	watchDone := make(chan struct{})
	watchStop := make(chan struct{})
	if known != nil {
		go func() {
			defer close(watchDone)
			watchFn(ctx, known, worktreePath, role, watchStop)
		}()
	}
	// The jailed process leads its own group (Setpgid), so pid == pgid.
	// Logged at spawn so a round that dies to an outside SIGKILL — not one
	// of daedalus's own kill paths — can be correlated with host logs
	// afterward.
	logger.Info("Jailed agent started", "Agent", selected, "PID", cmd.Process.Pid)
	// Task-log round-start block, written as soon as the group leader (and
	// so the pgid) exists — before the agent can produce anything. The
	// stage is the round's session role (empty for one-shot rounds); the
	// paired exit block below makes "currently running" derivable from the
	// log alone.
	appendTaskLog(ctx, fmt.Sprintf("jailed %s round started: stage=%s worktree=%s pgid=%d",
		selected, role, worktreePath, cmd.Process.Pid), "")
	err = waitCommand(ctx, cmd)
	if known != nil {
		close(watchStop)
		<-watchDone
		recordFn(ctx, known, worktreePath, role)
	}
	res := jailResult{Stdout: stdout.String(), Stderr: stderr.String()}
	// hands's session id is recorded from the round's own stream before any
	// classification return: the started event is minted before the first
	// model turn, so even a round killed at its first provider failure
	// leaves a resumable session behind — exactly the death a fix-round
	// resume recovers from.
	if selected == "hands" {
		if id, ok := handsSessionID(res.Stdout); ok {
			if role != "" {
				recordSession(ctx, worktreePath, role, id)
			}
			// The claim takes the id for every hands round: the session id
			// is the attribution invariant, and hands's stream carries it
			// whether or not the round chains a role.
			recordClaimSession(ctx, worktreePath, id)
		}
	}
	// Task-log round-exit block: the full output, captured before
	// classification — killed and exhausted rounds included,
	// whose output the callers otherwise discard.
	body := res.Stdout
	if res.Stderr != "" {
		body += "\n--- stderr ---\n" + res.Stderr
	}
	appendTaskLog(ctx, fmt.Sprintf("jailed %s round exited after %s",
		selected, time.Since(start).Round(time.Second)), body)
	// Structured api_error classification: the CLI's own machine-readable
	// report (claude result JSON, pi json stream) of a round that died
	// on a provider error. It routes into ErrAPIExhausted — whose path is
	// the rescue: immediate failover to the other provider here, then the
	// workflow's hourly heartbeat and, past its ceiling, a park to the
	// preserved aborted/ branch — instead of today's outcomes (a fatal
	// wipe for claude's exit 1, a silent success for pi's exit 0). The
	// worktree survives until the rescue decision: only the cleanup that
	// runs after the workflow ends touches it. A signaled death below
	// still outranks this report, exactly as it outranks the text markers.
	// The report carries its taxonomy kind: the exhaustion face keeps the
	// rescue above untouched, the generation-artifact face keeps the same
	// in-activity failover — minus the dry-hold, which its kind is exempt
	// from (the provider is not dry; runJailedKindFolders) — and hands the
	// workflow a short-timer re-run instead of the hourly crawl.
	apiErr, apiErrKind := agentAPIError(selected, res.Stdout)
	// hands's stuck class is a face of its own, parsed beside the api-error
	// report but never folded into it: the routing ruling (park to the
	// preserved branch, no re-run, no failover) needs the face unmixed, so
	// it must not inherit ErrAPIExhausted's failover-and-heartbeat rescue —
	// the workflow parks on the bare sentinel instead. hands's protocol is
	// the only one carrying a class field, so only its stream is scanned —
	// another agent's stdout can never mint this face by printing the event
	// shape.
	stuck := ""
	noDelivery := ""
	if selected == "hands" {
		stuck = handsStuck(res.Stdout)
		noDelivery = handsNoDelivery(res.Stdout)
	}
	if err != nil && !isWaitDelay(err) {
		// The loop watcher's own kill lands here as a signal death (it
		// SIGKILLs the group from the stream), so this check outranks the
		// deathSignal wrap below: the round died to its own detected
		// livelock, not to an outside signal. The wrap carries no output,
		// like the ErrAgentKilled wrap — the cause is the watcher's kill
		// on parsed structured events, and embedding output would let
		// agent text reach the classification.
		if loopWatch != nil && loopWatch.fired {
			return res, fmt.Errorf("%w: %s round repeated the identical tool call %d times: %w",
				ErrAgentLoop, selected, toolLoopThreshold, ErrAPIExhausted)
		}
		if sig := deathSignal(err); sig != "" {
			logDeath(logger, cmd, err, start, sig)
			// A signaled death is wait-status-derived, so it outranks the
			// output-text exhaustion markers below: an externally killed
			// round whose earlier stdout happens to contain one must not
			// park the run in the quota heartbeat. The wrap deliberately
			// carries no output — the diagnostics live in the death log
			// above, and embedding output here would let agent text forge
			// the workflow-side classification.
			return res, fmt.Errorf("%w: %w", ErrAgentKilled, err)
		}
		if stuck != "" {
			// Checked here — under the signal death, over the api-error
			// report — for the same reasons as everything above it: the
			// wait-status-derived death outranks any stream report, and
			// the two classes cannot coexist (one terminal failed event
			// per stream, one class per event). The wrap names the class
			// and the harness's reason (handsStuck's composite is never
			// empty on a match, so an event without a reason still lands
			// here, not on the generic path), and deliberately carries no
			// other output — classification rides the structured event,
			// never text the round printed.
			return res, fmt.Errorf("%w: %s round died on a stuck kill: %s",
				ErrAgentStuck, selected, stuck)
		}
		if noDelivery != "" {
			// Checked symmetric with the stuck kill, and for the same
			// reasons: the wait-status-derived death outranks the stream
			// report, and the classes cannot coexist (one terminal failed
			// event per stream, one class per event). The wrap names the
			// class and the harness's reason (handsNoDelivery's composite
			// is never empty on a match) and — like the stuck wrap —
			// carries no raw round output: classification rides the
			// structured event. It wraps no ErrAPIExhausted: the provider
			// was healthy by definition here (every turn completed with
			// tokens flowing — hands killed the round on its deliver
			// contract, not the wire), so the exhaustion rescue would only
			// re-run the kill whose byte-identical regeneration is the
			// proven failure mode. The stranded prose does ride, as the
			// salvage envelope (NoDeliveryCapturedText), so the slim
			// planner seat can hand the killed round's plan text to the
			// parse round instead of losing it, and the reviewer seat can
			// likewise route it through the verdict parse → repair as a
			// synthetic verdict; the envelope is omitted
			// when the capture is empty or already carries a marker — a
			// capture that could collide with the envelope degrades to
			// unsalvageable, never to a mis-sliced plan.
			noDelErr := fmt.Errorf("%w: %s round died on a no-delivery kill: %s",
				ErrAgentNoDelivery, selected, noDelivery)
			if captured := handsTextEvents(res.Stdout); captured != "" &&
				!strings.Contains(captured, noDeliveryCaptureBegin) &&
				!strings.Contains(captured, noDeliveryCaptureEnd) {
				noDelErr = fmt.Errorf("%w\n%s\n%s\n%s", noDelErr,
					noDeliveryCaptureBegin, captured, noDeliveryCaptureEnd)
			}
			return res, noDelErr
		}
		if apiErr != "" {
			return res, apiReportError(apiErrKind, selected, apiErr)
		}
		out := res.Stdout + res.Stderr
		// A round that died on its local integration ends on the
		// integration's own face — the same final-line rule the clean-exit
		// classification below holds — so the failure carries the
		// integration kind instead of falling into the exhaustion text
		// scan: an MCP transport or hook death is not a provider event, and
		// the structured reports above never speak for one. Mid-output
		// integration noise beside a provider death stays exhaustion, the
		// recorded provider shape (the final line names the provider, not
		// the integration).
		if last := finalOutputLine(out); last != "" && matchesAny(last, integrationFailureMarkers) {
			return res, apiIntegrationError(selected, out)
		}
		if matchesAny(out, apiExhaustionMarkers) || matchesAny(out, apiErrorTextMarkers) {
			return res, fmt.Errorf("%w: %w: %s", ErrAPIExhausted, err, redactSecrets(failureTail(out)))
		}
		return res, fmt.Errorf("ai-jail agent run: %w: %s", err, redactSecrets(failureTail(out)))
	}
	// A clean exit can still carry a structured api_error report (pi folds
	// provider failures and exits 0) — same rescue routing as above.
	if apiErr != "" {
		return res, apiReportError(apiErrKind, selected, apiErr)
	}
	// Exit-0 plain-text faces (aider, opencode, codex): their API failures
	// surface only as litellm/connection error text in otherwise-successful
	// output, so classify a marker hit as a failed round instead of a silent
	// success. All three streams are read, symmetric with the failed path
	// above — which CLI prints its failure face where is its business, not
	// this check's. The structured faces never reach this branch
	// (agentAPIError handled them above), which is what keeps the
	// forgeable match off claude and pi.
	// The match reads the final non-empty output line only
	// (finalOutputLine): whole-output matching classified the 2026-11-15
	// codex round as "agent api exhausted or unavailable" on the strength
	// of its mid-stream rmcp MCP noise — a round that had completed its
	// work — and an agent-authored diff or review prose quoting a marker
	// line is the same forge in miniature. A provider error does end its
	// output (the litellm faces are exit-time prints), so genuine
	// exhaustion survives the narrowing unchanged. The integration markers
	// are checked on the same line and outrank the exhaustion ones: a
	// round that ends on its MCP transport death is the integration face,
	// never the provider's.
	// ponytail: this match IS forgeable — a round whose last printed line
	// quotes a marker can still be mislabeled; accepted because the
	// markers are litellm/rmcp-internal shapes an agent has no honest
	// reason to end on, and the cost is bounded (failover, heartbeat,
	// park), never silent wrong work.
	if selected == "aider" || selected == "opencode" || selected == "codex" {
		if last := finalOutputLine(res.Stdout + res.Stderr); last != "" {
			out := res.Stdout + res.Stderr
			if matchesAny(last, integrationFailureMarkers) {
				return res, apiIntegrationError(selected, out)
			}
			if matchesAny(last, apiErrorTextMarkers) {
				return res, fmt.Errorf("%w: %s round reported an api error and exited clean: %s",
					ErrAPIExhausted, selected, redactSecrets(failureTail(out)))
			}
		}
	}
	return res, nil
}

// excludeAiderArtifacts creates aider's scratch dir (.daedalus-aider/,
// holding the staged prompt and its chat/input history) — see
// excludeAgentArtifacts for how that stays out of git's sight.
func excludeAiderArtifacts(worktreePath string) error {
	return excludeAgentArtifacts(worktreePath, ".daedalus-aider")
}

// excludeAgentArtifacts creates an agent's worktree scratch dir and keeps
// it out of git's sight by adding it to the worktree's info/exclude.
// info/exclude is what add -A/-N -A and git diff honor without ever
// touching a tracked file — the alternatives each pollute the deliverable:
// a .gitignore entry becomes a tracked change, and leaving the files plain
// lands them in every review diff and preserved branch. Idempotent: the
// pattern is appended only once per worktree.
func excludeAgentArtifacts(worktreePath, name string) error {
	if err := os.MkdirAll(filepath.Join(worktreePath, name), 0o755); err != nil {
		return err
	}
	out, err := runGit(context.Background(), "-C", worktreePath, "rev-parse", "--git-common-dir")
	if err != nil {
		return fmt.Errorf("resolve git dir: %w", err)
	}
	gitDir := strings.TrimSpace(string(out))
	if gitDir == "." || !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(worktreePath, gitDir)
	}
	line := name + "/"
	exclude := filepath.Join(gitDir, "info", "exclude")
	data, _ := os.ReadFile(exclude)
	if strings.Contains(string(data), line) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(exclude), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(exclude, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	var entry strings.Builder
	if len(data) > 0 && data[len(data)-1] != '\n' {
		entry.WriteByte('\n')
	}
	entry.WriteString(line)
	entry.WriteByte('\n')
	_, err = f.WriteString(entry.String())
	return err
}

// aiderModelMetadataArg and aiderModelSettingsArg are the scratch-dir paths
// handed to aider's --model-metadata-file / --model-settings-file, next to
// the staged prompt (excluded from git's sight by excludeAiderArtifacts).
// The metadata file is JSON despite the sibling settings file being YAML:
// aider's register_litellm_models parses the metadata file with json5.loads
// — no extension dispatch, no YAML fallback — and requires an object keyed
// by model name.
const (
	aiderModelMetadataArg = ".daedalus-aider/model.metadata.json"
	aiderModelSettingsArg = ".daedalus-aider/model.settings.yml"
)

// The self-hosted models aider rounds serve are absent from litellm's model
// DB, so litellm assumes a tiny default context window and aider over-fills
// context until the backend errors. 64k in / 8k out restore sane budgeting
// for aider's chat-history trimming and repo map. These are the fallbacks
// for an unset anthropic.context_tokens (which rides ContextTokensEnv and
// replaces the input side per round) and an unset anthropic.max_output_tokens
// (which rides MaxOutputTokensEnv and replaces the output side per round).
const (
	aiderMaxInputTokens  = 65536
	aiderMaxOutputTokens = 8192
)

// aiderSampler carries the openai section's sampler knobs, parsed from the
// round env. A nil field is omitted from the staged settings — absent from
// the wire request, never sent as null/0, so the backend's own sampler
// defaults stand (a sent default overriding them was the exact bug class
// that motivated these knobs). ThinkingOff is the resolved wire-level
// disable-thinking signal (WireThinkingEnv, see wireThinkingEnv); false
// stages nothing, exactly like a nil sampler field.
type aiderSampler struct {
	TopP, Temperature, PresencePenalty, TopK, MinP, RepetitionPenalty *float64
	ThinkingOff                                                       bool
}

// samplerFromEnv parses the DAEDALUS_* sampler exports out of the round
// env. An export is only written when its config field is set, so an
// absent (or stale hand-set malformed) var simply stays nil. Non-finite
// values (e.g. the stale-ambient DAEDALUS_TOP_P=nan class) are rejected
// like any other malformed var — mirroring Config.validate, which the env
// channel bypasses — so they can never reach a staged file and blow up
// json.Marshal (pi) or render as a junk YAML float (aider).
func samplerFromEnv(env []string) aiderSampler {
	parse := func(name string) *float64 {
		v, err := strconv.ParseFloat(envLookup(env, name), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil
		}
		return &v
	}
	return aiderSampler{
		TopP:              parse(config.TopPEnv),
		Temperature:       parse(config.TemperatureEnv),
		PresencePenalty:   parse(config.PresencePenaltyEnv),
		TopK:              parse(config.TopKEnv),
		MinP:              parse(config.MinPEnv),
		RepetitionPenalty: parse(config.RepetitionPenaltyEnv),
		ThinkingOff:       envLookup(env, config.WireThinkingEnv) == "off",
	}
}

// yamlFloat renders v as a YAML 1.1 float literal — always carrying a
// decimal point, because aider's settings loader (pyyaml) reads a bare
// "1e-05" as a string.
func yamlFloat(v float64) string {
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// stageAiderModelFiles writes aider's model metadata and settings for the
// prefixed model name the argv flag passes, keyed by that same name.
// maxInputTokens is the context window the metadata declares — the config's
// anthropic.context_tokens when set, the constant otherwise; maxOutputTokens
// is the completion cap — anthropic.max_output_tokens when set, the
// constant otherwise. sampler's non-nil fields join the settings' request
// params (see aiderSampler). The metadata file is a JSON object keyed by
// model name — a YAML sequence fails aider's json5 parse and aider then
// only logs a stderr warning before continuing on litellm's tiny default
// budget, which is exactly the silent over-fill this file exists to
// prevent. Both files are needed: the metadata alone changes aider's
// internal arithmetic (context budgeting, history trimming) but not the
// wire request, so the completion cap must also ride
// extra_params.max_tokens. Standard litellm params (temperature, top_p,
// presence_penalty, repetition_penalty) sit at extra_params' top level;
// the provider-specific top_k/min_p sit under extra_body — litellm's
// syntax for params it does not map natively.
func stageAiderModelFiles(worktreePath, prefixedModel string, maxInputTokens, maxOutputTokens int, sampler aiderSampler) error {
	metadata, err := json.Marshal(map[string]any{
		prefixedModel: map[string]int{
			"max_input_tokens":  maxInputTokens,
			"max_output_tokens": maxOutputTokens,
		},
	})
	if err != nil {
		return err
	}
	var settings strings.Builder
	fmt.Fprintf(&settings, "- name: %s\n  extra_params:\n    max_tokens: %d\n",
		prefixedModel, maxOutputTokens)
	if sampler.TopP != nil {
		fmt.Fprintf(&settings, "    top_p: %s\n", yamlFloat(*sampler.TopP))
	}
	if sampler.Temperature != nil {
		fmt.Fprintf(&settings, "    temperature: %s\n", yamlFloat(*sampler.Temperature))
	}
	if sampler.PresencePenalty != nil {
		fmt.Fprintf(&settings, "    presence_penalty: %s\n", yamlFloat(*sampler.PresencePenalty))
	}
	if sampler.RepetitionPenalty != nil {
		fmt.Fprintf(&settings, "    repetition_penalty: %s\n", yamlFloat(*sampler.RepetitionPenalty))
	}
	if sampler.TopK != nil || sampler.MinP != nil || sampler.ThinkingOff {
		settings.WriteString("    extra_body:\n")
		if sampler.TopK != nil {
			fmt.Fprintf(&settings, "      top_k: %s\n", yamlFloat(*sampler.TopK))
		}
		if sampler.MinP != nil {
			fmt.Fprintf(&settings, "      min_p: %s\n", yamlFloat(*sampler.MinP))
		}
		if sampler.ThinkingOff {
			// The disable-thinking encoding, Qwen3-template convention (see
			// OpenAIConfig.DisableThinking for the probe-owed caveat).
			settings.WriteString("      chat_template_kwargs:\n        enable_thinking: false\n")
		}
	}
	dir := filepath.Join(worktreePath, ".daedalus-aider")
	if err := os.WriteFile(filepath.Join(dir, filepath.Base(aiderModelMetadataArg)), metadata, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, filepath.Base(aiderModelSettingsArg)), []byte(settings.String()), 0o644)
}

// logDeath records post-mortem telemetry for a jailed round that died to
// a signal: which signal (daedalus's own kill paths fire only at activity
// timeouts and cancel via context, so a signal here means something
// outside daedalus killed the group leader), what survived in the process
// group after the leader died (escaped descendants, with their memory
// footprint), and how long the round ran. Logged before killGroup sweeps,
// so the snapshot shows the survivors.
func logDeath(logger log.Logger, cmd *exec.Cmd, err error, start time.Time, sig string) {
	logger.Error("Jailed agent died abruptly",
		"Error", err,
		"Exit", sig,
		"PGID", cmd.Process.Pid,
		"Elapsed", time.Since(start).Round(time.Second),
		"GroupAfterDeath", groupSnapshot(cmd.Process.Pid))
}

// deathSignal describes the exit of a failed command when it was killed by
// a signal rather than exiting on its own, "" otherwise. Only abrupt
// deaths are worth post-mortem telemetry.
func deathSignal(err error) string {
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		return ""
	}
	ws, ok := ee.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return ""
	}
	return fmt.Sprintf("signal %d (%s)", ws.Signal(), ws.Signal())
}

// snapshotTimeout bounds a process-group snapshot: telemetry must never
// wedge the activity it is trying to explain.
const snapshotTimeout = 2 * time.Second

// groupSnapshot lists the surviving members of process group pgid (pid,
// parent, RSS in KB, command) for post-mortem telemetry. macOS has no
// /proc, so the whole table is listed and filtered. Best-effort: any
// failure yields "".
func groupSnapshot(pgid int) string {
	if pgid <= 0 {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-axo", "pid=,ppid=,pgid=,rss=,command=").Output()
	if err != nil {
		return ""
	}
	want := strconv.Itoa(pgid)
	var lines []string
	for line := range strings.SplitSeq(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 4 && fields[2] == want {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	return strings.Join(lines, "\n")
}

// apiExhaustionMarkers are the phrases provider APIs (and their CLIs) emit
// when the account is out of quota, rate-limited, or the service is
// overloaded. Matching them labels the halt so operators can tell "resume
// with `daedalus continue` later" apart from a code failure.
var apiExhaustionMarkers = []string{
	"rate limit", "rate_limit", "quota", "credit balance", "insufficient", "usage limit", "402", "429", "overloaded",
}

// apiErrorTextMarkers are the plain-text faces of an API-level failure —
// the litellm error classes and connection failures aider (and, in plain
// text mode, opencode and codex) print into their output when the provider fails,
// with no structured event and often a clean exit 0. They extend the
// exhaustion match on a failed round's output and are the only
// classification a clean-exiting plain-text round can get (see the
// success-path check in runJailedRoundFolders). The structured faces
// (claude result JSON, pi json stream) never depend on these — text an
// agent printed cannot decide their rounds.
var apiErrorTextMarkers = []string{
	"litellm.internalservererror",
	"litellm.serviceunavailableerror",
	"litellm.apitimeouterror",
	"litellm.ratelimiterror",
	"api connection error",
}

// integrationFailureMarkers are the plain-text faces of a jailed round's
// local-integration failure — the MCP transport shapes an agent prints
// when a configured local integration cannot be reached or its channel
// dies (the 2026-11-15 codex run's rmcp face: "http request failed" /
// "Transport channel closed" against its loopback MCP endpoint). They are
// matched on the final non-empty output line only (finalOutputLine),
// never across a whole stream: mid-output integration noise beside
// completed work is the recorded healthy shape — codex reports the
// transport failure and finishes the round anyway — and an agent's own
// diff or review prose quoting a marker line must not mint a failure. A
// matched line classifies the round as ErrAgentIntegration, never as
// provider exhaustion. Deliberately absent: connection-refused and bare
// "http request failed" family shapes that a provider dial or a webfetch
// could print with equal honesty — a provider connection failure is the
// exhaustion markers' face (checked beside these, and the two sets are
// disjoint on purpose), and a webfetch death is a round failure, not an
// integration verdict. ponytail: the set is the two transport shapes the
// failed run recorded; a live round's own vocabulary grows it.
var integrationFailureMarkers = []string{
	"rmcp",
	"transport channel closed",
}

// errAgentStart marks a jailed round whose agent process never launched —
// ai-jail itself failed to spawn. It says nothing about any conversation,
// so the session-resume fallback must not treat it as a dead session.
// Unexported: it only feeds brokenResume's exclusion set in this package.
var errAgentStart = errors.New("ai-jail agent start failed")

// ErrAPIExhausted marks an agent or reviewer run that failed because the
// provider API is out of quota or unavailable. Activities do not retry;
// the workflow heartbeats — sleeping an hour and retrying the same round,
// up to five times — and parks the run for a maintainer restart once the
// API is still exhausted past that. Either way the work is preserved on
// the aborted/ branch and the run is resumable via `daedalus continue`.
var ErrAPIExhausted = errors.New("agent api exhausted or unavailable")

// APIErrorKind is the taxonomy kind of an agent API failure — the typed
// classification that rides an activity error across the activity→workflow
// boundary (typedAPIError attaches it as application-error detail data,
// the one field that survives that boundary as data rather than text) and
// that the workflow's backoff dispatches on. Provider transients are not a
// kind of their own: the transientProviderReason rider reclassifies them
// at the same boundary as before, into the exhaustion face.
type APIErrorKind int

const (
	// APIExhausted marks provider 429/dry (and, from the relay pool's
	// landing onward, a full-pool-dry relay failure): the workflow's
	// hourly five-heartbeat backoff, unchanged from the pre-kind
	// behavior.
	APIExhausted APIErrorKind = iota + 1
	// APIGenerationArtifact marks a retriable model-output artifact — a
	// terminal hands failed event carrying class "retriable" whose reason
	// is the model's own turn coming back broken (the incomplete_tool_call
	// family, generationArtifactReason). The work is good, the generation
	// was not: the workflow re-runs the round on a short timer, capped,
	// then parks — never the hourly crawl.
	APIGenerationArtifact
	// APIPoolConfig marks a pool configuration failure — a relay no-match
	// for the requested model, or a pinned/assigned pool entry deleted or
	// disabled-and-failing: non-retriable config error, the workflow parks
	// fast with the model and pool state named. Nothing in this package
	// mints it yet — the relay's loud 4xx that carries it lands with the
	// relay core; the kind and the workflow's handling exist first so the
	// taxonomy is complete at the boundary.
	APIPoolConfig
	// APIIntegrationSetup marks a local-integration failure — an MCP
	// server connection or transport, a hook transport, or the jailed
	// ai-memory command unavailable: the agent's own configuration reached
	// for a local integration and the sandbox or the host could not serve
	// it. Nothing about the provider is wrong, so it is minted as its own
	// face (apiIntegrationError) with no ErrAPIExhausted membership — no
	// failover, no dry-hold, no quota heartbeat (the 2026-11-15 codex run
	// mislabeled exactly this as "agent api exhausted or unavailable" and
	// would have benched a healthy provider for it) — and the workflow
	// parks with the captured diagnostics.
	APIIntegrationSetup
	// APIAuthConfig marks a provider authentication/configuration
	// rejection — the provider refused the request on its credentials or
	// endpoint configuration (the recorded HTTP 401 "Missing
	// Authentication header" that previously reached the workflow as
	// exhaustion and sent an operator fixing the wrong layer). Nothing
	// about capacity is wrong: no ErrAPIExhausted membership, so no
	// in-activity failover, no dry-hold, and no quota heartbeat — the
	// workflow parks fast with the category, the provider's evidence, and
	// the next diagnostic action (the wire's credentials/endpoint
	// configuration). Distinct from quota/rate-limit exhaustion (429),
	// which keeps the exhaustion face's bounded hourly retry: a 401 is a
	// configuration refusal, a 429 a capacity state. Detection is
	// authConfigRejection (agentstream.go), keyed to the status word and
	// the rejection vocabulary — never ambiguous text.
	APIAuthConfig
)

// APIError is the typed face of a classified agent API failure. The msg
// names its kind — the exhausted face keeps ErrAPIExhausted's exact
// wording, the artifact face says "generation artifact" and must never say
// "api exhausted" — and the chain carries the family sentinel where the
// kind's remediation still starts from it: the in-activity provider
// failover and the session-resume exclusion read ErrAPIExhausted
// membership, exactly as they did before kinds existed, and a
// generation-artifact failure keeps both (the same conversation handed to
// the other provider may not produce the artifact). A pool-config error
// wraps nothing — non-retriable config error, no failover, no dry-hold,
// no heartbeat.
type APIError struct {
	Kind  APIErrorKind
	cause error
	msg   string
}

func (e *APIError) Error() string { return e.msg }
func (e *APIError) Unwrap() error { return e.cause }

// apiReportError renders the structured api-error report agentAPIError
// extracted from a round's stream, per its taxonomy kind. The exhausted
// face is ErrAPIExhausted's historical wrap, byte-identical (the payload
// redacted of credential shapes, which no recorded payload carried —
// redactSecrets); the artifact face is its own label — truthful about what
// killed the round, never the exhaustion wording isAPIExhaustion's
// workflow-side match would claim; the pool-config face is the typed
// wrapper with no cause (a config error joins no family — no failover, no
// dry-hold, no heartbeat); the auth/config face is its own typed wrapper,
// likewise cause-free and likewise fast-parked by the workflow — the
// provider refused the request's credentials/configuration, and no retry
// answers a wrong key. Any kind the helper has no truthful face for is
// refused, not rendered as exhaustion: the wrap names the unknown kind and
// carries no ErrAPIExhausted membership, so a kind this helper predates
// degrades to an ordinary bounded round failure instead of silently
// stamping the hourly face.
func apiReportError(kind APIErrorKind, agent, apiErr string) error {
	// The payload is provider-issued text that may quote the request's own
	// credentials (an echoed bad key, an authorization header) — no
	// rendered error carries a credential value, so every face redacts
	// before rendering.
	apiErr = redactSecrets(apiErr)
	if kind == APIGenerationArtifact {
		return &APIError{
			Kind:  kind,
			cause: ErrAPIExhausted,
			msg:   "agent api generation artifact (retriable): " + agent + " round died on an api error: " + apiErr,
		}
	}
	if kind == APIPoolConfig {
		return &APIError{
			Kind: kind,
			msg:  "agent api pool config error (non-retriable): " + agent + " round died on an api error: " + apiErr,
		}
	}
	if kind == APIAuthConfig {
		return &APIError{
			Kind: kind,
			msg: "agent api authentication/configuration rejected (non-retriable): " + agent +
				" round was refused by the provider (fix the provider credentials/endpoint configuration for this agent — no retry, failover, or quota wait answers a credential refusal): " + apiErr,
		}
	}
	if kind == APIExhausted {
		return fmt.Errorf("%w: %s round died on an api error: %s", ErrAPIExhausted, agent, apiErr)
	}
	return fmt.Errorf("agent api error report (unknown kind %d): %s round died on an api error: %s",
		kind, agent, apiErr)
}

// apiIntegrationError renders the integration face (APIIntegrationSetup):
// the typed wrapper whose chain carries its own sentinel (ErrAgentIntegration)
// and nothing else — an integration failure joins no provider family (no
// failover, no dry-hold, no heartbeat), and the sentinel membership is
// what keeps the fresh-session fallback (brokenResume) from spending its
// one start re-entering a dead integration — with the agent and the
// round's captured output named. The output is the diagnostic the
// workflow's park reason and Temporal failure carry; the task log already
// holds it verbatim, and the rendered copy is redacted of credential
// shapes (redactSecrets) — the criterion is that no rendered error carries
// a credential value, and a captured round output is the one place an
// agent could have echoed one. The message must never carry
// ErrAPIExhausted's text — the exhaustion family's workflow-side match is
// a text match over the error, and this face is not a member.
func apiIntegrationError(agent, out string) error {
	return &APIError{
		Kind:  APIIntegrationSetup,
		cause: ErrAgentIntegration,
		msg: fmt.Sprintf("agent local integration failed (not a provider error): %s round lost a local integration (mcp/hook/ai-memory): %s",
			agent, redactSecrets(out)),
	}
}

// secretKeyPattern matches OpenAI-shaped and Anthropic-shaped key literals
// (sk-…, sk-ant-…, sk-proj-…) — the credential shapes the relay pool's
// wires carry — case-insensitive, since real key bodies mix case
// (sk-ant-api03-…), and long enough (12+ body characters) that a
// diagnostic naming "sk-test" or similar short fixture text survives
// untouched.
var secretKeyPattern = regexp.MustCompile(`(?i)\bsk-(?:ant-|proj-)?[a-z0-9_-]{12,}`)

// secretBearerPattern matches a bearer-token authorization value: the
// scheme word plus the token that follows it. The separator is same-line
// whitespace only — [ \t], never \s — so a "bearer" at a line's end cannot
// reach across the newline and mask the next line's first token (redaction
// never crosses a line boundary).
var secretBearerPattern = regexp.MustCompile(`(?i)\bbearer[ \t]+[a-z0-9._~+/=-]{8,}`)

// secretHeaderPattern matches a credential-bearing header, variable, or
// assignment name (x-api-key:, authorization:, api_key=, … — variable-name
// prefixes like ANTHROPIC_API_KEY included, so an environment dump is
// covered) through the rest of its line — the shape a rendered environment
// or request dump quotes. End-of-line reach keeps multi-token values
// (Authorization: Basic dXNlcjpwYXNzd29yZA==) from leaking past the first
// token. The separator is same-line whitespace only — [ \t], never \s, on
// either side of [: =] — so a credential name at a line's end cannot reach
// across the newline and mask the line that follows (redaction never
// crosses a line boundary).
var secretHeaderPattern = regexp.MustCompile(`(?i)([a-z0-9_-]*(?:x-api-key|api-key|api_key|authorization|auth-token|access-token|auth_token|access_token))([ \t]*[:=][ \t]*)\S.*`)

// secretURLUserPattern matches credentials embedded in an endpoint URL's
// userinfo position (https://key@host — the shape a relay endpoint or
// webhook URL can carry) — endpoint context renders without embedded
// credentials.
var secretURLUserPattern = regexp.MustCompile(`(?i)\b(https?://)([^\s/@]+)@`)

// redactSecrets masks credential-shaped substrings — key literals, bearer
// values, credential-header assignments, userinfo in URLs — replacing the
// value with a ***REDACTED*** marker while keeping the surrounding
// diagnostic. The acceptance criterion it serves: no rendered error, park
// reason, workflow failure, or logging context includes an API key, auth
// token, or other credential value; endpoint context renders without
// embedded credentials. Matched on credential shapes, never free text, so
// the redaction cannot mangle an ordinary diagnostic, and every match is
// line-bounded (the separators are [ \t], never \s — a match never
// crosses a newline); applied where a
// round's provider response or captured output is rendered into an error
// (apiReportError, apiIntegrationError, the plain-text failure wraps).
func redactSecrets(s string) string {
	s = secretKeyPattern.ReplaceAllString(s, "sk-***REDACTED***")
	s = secretBearerPattern.ReplaceAllString(s, "bearer ***REDACTED***")
	s = secretHeaderPattern.ReplaceAllString(s, "$1$2***REDACTED***")
	s = secretURLUserPattern.ReplaceAllString(s, "$1***REDACTED***@")
	return s
}

// apiErrorKind reports the taxonomy kind an error carries, false when it
// is no agent API failure. Kind-bearing errors answer through the typed
// face; any other ErrAPIExhausted-family error (the text-marker wraps, the
// both-providers-dry hold, the loop kill) answers exhausted — the family's
// remediation is theirs.
func apiErrorKind(err error) (APIErrorKind, bool) {
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.Kind, true
	}
	if errors.Is(err, ErrAPIExhausted) {
		return APIExhausted, true
	}
	return 0, false
}

// typedAPIError re-renders an activity error that carries a taxonomy kind
// as a temporal application error with the kind attached as detail data.
// Across the activity→workflow boundary a plain error survives only as its
// message text — every wrap's %w chain is flattened, so a typed Go value
// on the chain would never reach the workflow — and the detail data is
// the one typed field that does cross, decoded workflow-side into the
// same APIErrorKind. The message carries verbatim (every workflow-side
// text match and park reason reads it unchanged); the error type stays
// empty so ApplicationError.Error() renders exactly that message. Errors
// with no kind pass through untouched.
func typedAPIError(err error) error {
	if err == nil {
		return err
	}
	kind, ok := apiErrorKind(err)
	if !ok {
		return err
	}
	return temporal.NewApplicationError(err.Error(), "", kind)
}

// ErrAgentSlotsBusy marks a jailed round that queued for a concurrency
// slot past slotWaitTimeout and gave up without launching the agent. The
// workflow answers it like the quota heartbeat, not like a timeout: back
// off briefly and re-queue the same round unchanged — a timeout would be
// miscounted against the streak and answered with a continuation prompt
// for partial work that never happened. Its text deliberately avoids every
// apiExhaustionMarker so isAPIExhaustion cannot claim it.
var ErrAgentSlotsBusy = errors.New("all jailed-agent slots busy")

// ErrAgentKilled marks a jailed round whose process died to a signal —
// an abrupt death without a report: an external kill, or one of daedalus's
// own group kills (the activity-timeout context kill, or the shutdown
// drain's kill once the restart grace expired — see waitCommand; in both
// the ExitError from the SIGKILL outranks the context error in cmd.Wait).
// Derived from the wait status in-worker, never from output text, so the
// workflow can trust the classification: it answers a killed round with a
// continuation from partial work, like a timeout — which is also how a
// worker-status recapture classifies a round its dead worker never
// reported. The wrap carries no output — the workflow must not classify on
// text an agent printed.
var ErrAgentKilled = errors.New("jailed agent killed by signal")

// ErrAgentLoop marks a jailed pi round daedalus killed mid-run because its
// structured stream showed toolLoopThreshold consecutive identical tool
// calls — the degenerate livelock a weak model falls into: every call
// succeeds, so activity heartbeats stay fresh and no error surface ever
// fires, and without the kill the round burns its entire budget producing
// nothing. The kill decision comes from parsed tool_execution_start
// events (identity = tool name plus canonicalized arguments, generated
// call ids excluded), never from output text, so it is not forgeable.
//
// It deliberately wraps ErrAPIExhausted at the return site — family
// membership, not the killed face: the exhaustion path is the established
// remediation for a poisoned conversation. The in-activity failover first
// hands the same conversation to the other provider (a different model may
// break the loop), and the workflow's retry then runs the round in a fresh
// pi session (AgentRunInput.FreshRetry), which is what actually drops the
// degenerate transcript. The killed face was the wrong answer: its
// continuation reply resumes the very conversation that looped, and the
// fresh-session fallback behind brokenResume never fires for a first
// round, where the livelock lives.
var ErrAgentLoop = errors.New("jailed agent stuck in an identical-tool-call loop")

// ErrAgentStuck marks a jailed hands round the hands harness itself killed
// as stuck — its structured stream's terminal failed event carrying class
// "stuck": the harness's own verdict that the round produced no wire
// events for its silence window (prompt-prefill time included), the window
// in the reason. Machine-parsed from the class field beside the retriable
// api-error class, never from output text, and its own face on purpose:
// it wraps nothing and inherits no remediation family — not
// ErrAPIExhausted's failover, not the killed face's continuation — so the
// ruled routing lands on the bare sentinel alone: the workflow's
// isAgentStuck branches park the run (work preserved on the aborted/
// branch, operator restarts via `daedalus continue`), never re-run the
// round and never fail over. brokenResume excludes it for the same
// reason: a stuck kill of a resumed round surfaces untouched instead of
// spending its one fresh start re-entering the silence it was killed
// for. The class and reason still reach the task log's round-exit dump
// and the park reason.
var ErrAgentStuck = errors.New("jailed agent round stuck")

// ErrAgentNoDelivery marks a jailed hands round the hands harness killed
// on its deliver contract — its structured stream's terminal failed event
// carrying class "no-delivery": every model turn completed cleanly (the
// provider was healthy — the live kill of 2026-11-09 shows both strikes
// finishing with normal token flow) but none ended in the forced delivery
// tool call, so hands's no-tool-call strike budget killed the round with
// its full prose stranded in the stream. Machine-parsed from the class
// field beside the stuck class, never from output text, and its own face
// on purpose: it wraps nothing and inherits no remediation family — not
// ErrAPIExhausted's failover and quota heartbeat (the provider is healthy;
// the rescue would only re-run a round whose byte-identical regeneration
// is the live-proven failure mode), not the killed face's continuation
// reply. The workflow routes it like ErrAgentStuck — park, work preserved
// on the aborted/ branch, operator restarts via `daedalus continue` —
// with two exceptions: the slim planner seat salvages instead of parking,
// feeding the stranded prose (the capture envelope below) to the parse
// round, because a plan round's deliverable IS the prose and the kill did
// not damage it; and the reviewer seat likewise — its captured prose rides
// the verdict parse → repair into a synthetic verdict (fail-open), for the
// same reason: a review's deliverable is the prose too. brokenResume
// excludes it like stuck: a no-delivery kill
// of a resumed round surfaces untouched instead of spending its one fresh
// start re-entering the same contract kill. The class and reason still
// reach the task log's round-exit dump and the park reason.
var ErrAgentNoDelivery = errors.New("jailed agent round delivered nothing")

// ErrAgentIntegration marks a jailed round that failed because a local
// integration the agent's own configuration reaches for — an MCP server
// connection or transport, a hook transport, or the jailed ai-memory
// command — was unavailable or died at its transport. It is its own face
// on purpose (the pool-config pattern): the only thing its face wraps is
// this sentinel, so it joins no provider remediation family — not
// ErrAPIExhausted's failover and quota heartbeat
// (the provider was never the failing party; the 2026-11-15 codex run
// mislabeled exactly this — an rmcp MCP transport dead against the jail's
// closed loopback — as "agent api exhausted or unavailable" and would have
// benched a healthy provider and crawled the hourly heartbeat for it), not
// the killed face's continuation. The captured output rides the wrap, so
// the park reason and the Temporal failure show what the integration said;
// the task log carried the same output before classification. The workflow
// parks (apiBackoff's integration face). The message never carries
// ErrAPIExhausted's text — the exhaustion family's workflow-side match is
// a text match, and this face is not a member.
var ErrAgentIntegration = errors.New("agent local integration failed")

// noDeliveryCaptureBegin and noDeliveryCaptureEnd bracket the stranded
// round text inside an ErrAgentNoDelivery error's message — the salvage
// envelope the workflow extracts with NoDeliveryCapturedText. The markers
// are daedalus-internal shapes: written into the wrap by the no-delivery
// branch above, read by NoDeliveryCapturedText, matched by nothing else.
// A capture that already carries either marker is shipped without the
// envelope (the branch checks), so salvage degrades to the plain park
// rather than risk handing the parse round a mis-sliced plan.
const (
	noDeliveryCaptureBegin = "daedalus captured round text begins:"
	noDeliveryCaptureEnd   = "daedalus captured round text ends"
)

// NoDeliveryCapturedText extracts the stranded round text a no-delivery
// kill's error carries — the text between the envelope markers, outer
// whitespace trimmed (SlimParse trims again) — "" when err is not a
// no-delivery error or carries no capture (the envelope is omitted when
// the capture was empty or marker-colliding).
func NoDeliveryCapturedText(err error) string {
	if err == nil {
		return ""
	}
	_, rest, ok := strings.Cut(err.Error(), noDeliveryCaptureBegin)
	if !ok {
		return ""
	}
	text, _, _ := strings.Cut(rest, noDeliveryCaptureEnd)
	return strings.TrimSpace(text)
}

// maxFailureTailBytes caps the rendered failure message: ai-jail prints its
// multi-KB access-report banner before exec'ing the agent, so the banner
// dominates the message head and Temporal/UI truncation cuts the exit-time
// error at the tail before anyone sees it. Carry the tail — the face that
// names the death — instead, the same final-line rule finalOutputLine
// (below) already applies to classification.
const maxFailureTailBytes = 2000

// failureTail returns out unchanged when it fits in maxFailureTailBytes,
// otherwise the last maxFailureTailBytes bytes advanced to the first
// newline at or after the cut so the first kept line is whole. The banner
// head is noise; the tail carries the exit-time error line.
func failureTail(out string) string {
	if len(out) <= maxFailureTailBytes {
		return out
	}
	tail := out[len(out)-maxFailureTailBytes:]
	if i := strings.IndexByte(tail, '\n'); i >= 0 {
		return tail[i+1:]
	}
	return tail
}

// finalOutputLine returns a round's captured output trimmed to its last
// non-empty line — the face the exit-0 plain-text classification reads.
// The clean-exit marker match was whole-output: any marker anywhere in a
// successful round's stream classified it as a provider failure, and the
// 2026-11-15 codex run's rmcp MCP noise (mid-stream, beside completed
// work) landed exactly there — "agent api exhausted or unavailable" on a
// round that had finished its work. An agent-authored diff or review prose
// quoting a marker line is the same forge in miniature; only a round that
// ENDS on its failure face is classified by it — a provider error does end
// its output (the litellm faces are exit-time prints), so genuine
// exhaustion survives the narrowing unchanged.
func finalOutputLine(out string) string {
	for out != "" {
		i := strings.LastIndexByte(out, '\n')
		var line string
		if i < 0 {
			line, out = out, ""
		} else {
			line, out = out[i+1:], out[:i]
		}
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// matchesAny reports whether s contains any marker, case-insensitively.
// An all-digit marker matches only at digit boundaries — never inside a
// longer digit run: "402" must hit "HTTP 402" and "error: 402" but never
// the 402 inside a session uuid's …2a8464029e36. A bare substring match
// let exactly that uuid classify a round as api-exhausted (the live
// misclassification of 2026-11-09 — a hands no-delivery kill whose output
// carried its session ids, one of which embeds "402"), which is the
// concrete cost the exhausted-text scan's forgeability note accepted;
// digit runs in round content (uuids, timestamps, line numbers, code) are
// the everyday case, so the all-digit markers — the only ones a digit run
// can swallow or fake — are held to the boundary rule. Non-digit markers
// keep the plain substring: letters cannot hide inside a digit run, and
// the phrase markers are litellm/provider vocabulary no honest round
// content carries.
func matchesAny(s string, markers []string) bool {
	s = strings.ToLower(s)
	return slices.ContainsFunc(markers, func(m string) bool {
		if strings.Trim(m, "0123456789") != "" {
			return strings.Contains(s, m)
		}
		return containsAtDigitBoundary(s, m)
	})
}

// containsAtDigitBoundary reports whether marker occurs in s with no
// ASCII digit on either side of the occurrence. Each occurrence is
// checked and the scan resumes past its first byte, so a digit-adjacent
// hit never masks a later clean one.
func containsAtDigitBoundary(s, marker string) bool {
	for i := 0; i+len(marker) <= len(s); {
		at := strings.Index(s[i:], marker)
		if at < 0 {
			return false
		}
		at += i
		cleanBefore := at == 0 || !isASCIIDigit(s[at-1])
		end := at + len(marker)
		cleanAfter := end == len(s) || !isASCIIDigit(s[end])
		if cleanBefore && cleanAfter {
			return true
		}
		i = at + 1
	}
	return false
}

// isASCIIDigit reports whether c is an ASCII digit.
func isASCIIDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// activityLogger returns the activity-scoped logger, falling back to a
// discard logger outside a real activity context (unit tests invoke
// activities directly; the SDK panics in that case by design).
func activityLogger(ctx context.Context) (l log.Logger) {
	l = log.NewStructuredLogger(slog.New(slog.DiscardHandler))
	defer func() { recover() }()
	if al := activity.GetLogger(ctx); al != nil {
		l = al
	}
	return l
}

// pipeDrainDelay bounds how long Cmd.Wait keeps waiting once the command has
// exited or been killed: a descendant that escaped the process group (setsid)
// can inherit and hold the output pipes, and without this deadline the copy
// goroutines block on it forever — leaking the whole activity goroutine past
// every Temporal timeout.
const pipeDrainDelay = 5 * time.Second

// setProcessGroup puts the subprocess in its own process group and arranges
// for the whole group to be SIGKILLed on context cancellation, so a timeout
// cannot orphan the subprocess's children; pipeDrainDelay keeps Wait from
// hanging on a descendant that slipped out of the group with the pipes.
// Callers pair it with killGroup, which sweeps the group when the round
// finishes (see killGroup for why cancellation alone is not enough).
func setProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = pipeDrainDelay
}

// killGroup SIGKILLs the command's whole process group and is deferred at
// every spawn site so the round leaves no descendants behind, however the
// child exited. Cancellation-only killing is not enough: a child that dies
// or exits on its own — a crashed jail, a test runner that backgrounded
// workers and quit — leaves its children running in the group, orphaned.
// After the direct child is gone the sweep is harmless: the group is empty
// (ESRCH) or holds only descendants, and the pid-recycling window between
// Wait returning and this kill is nanoseconds.
func killGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}

// isWaitDelay reports whether err is exec.ErrWaitDelay, which Wait returns
// only when the child itself exited successfully but a leftover descendant
// was still holding the output pipes when WaitDelay expired. That is a
// success for the round — the collected output stands and killGroup sweeps
// the descendant — not a failure.
func isWaitDelay(err error) bool {
	return errors.Is(err, exec.ErrWaitDelay)
}

// shutdownDrainGrace is how long an in-flight child command keeps running
// on its own after the activity worker begins shutting down (a worker
// restart's SIGTERM) before it is killed and reaped so the round's outcome
// still reaches Temporal. The kill's worst-case teardown — pipeDrainDelay
// for a pipe-holding escaped descendant, then logDeath's groupSnapshot —
// must fit with it inside the daemon's WorkerStopTimeout
// (cmd/daedalus workerStopGrace, 30s), leaving margin for the result or
// failure RPC to flush: 20s + 5s + 2s ≈ 27s. A var so tests can shorten it.
var shutdownDrainGrace = 20 * time.Second

// workerStopChannel returns the channel closed when the activity worker is
// stopping, nil outside a real activity context (unit tests invoke
// activities directly; the SDK panics in that case by design).
func workerStopChannel(ctx context.Context) <-chan struct{} {
	defer func() { recover() }()
	return activity.GetWorkerStopChannel(ctx)
}

// waitCommand waits for a started command the way cmd.Wait does. When the
// activity worker begins shutting down, the command keeps
// shutdownDrainGrace to finish on its own — a near-done round still reports
// success — then the whole process group is SIGKILLed and reaped, so the
// activity returns through its normal error classification and Temporal
// records an outcome instead of holding a silent ghost attempt for a worker
// identity that no longer exists (the wedge that orphaned jailed rounds on
// every restart before the drain existed).
func waitCommand(ctx context.Context, cmd *exec.Cmd) error {
	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()
	stop := workerStopChannel(ctx)
	if stop == nil {
		return <-waitDone
	}
	timer := time.NewTimer(shutdownDrainGrace)
	defer timer.Stop()
	select {
	case err := <-waitDone:
		return err
	case <-ctx.Done():
		// Activity-level cancellation (a round timeout, a server cancel):
		// CommandContext's Cancel kills the group; reap the exit here.
		return <-waitDone
	case <-stop:
		// The worker is shutting down: let the round finish within the
		// drain grace, then kill it so its outcome lands inside the
		// daemon's WorkerStopTimeout window.
		select {
		case err := <-waitDone:
			return err
		case <-ctx.Done():
			return <-waitDone
		case <-timer.C:
			if cmd.Process != nil {
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			return <-waitDone
		}
	}
}
