// Package version exposes the CLI's version. Releases are identified by git
// tags (CI tags each green master merge with the next version); a binary
// knows its version through an ldflags-injected value (see `make build`) or
// Go's build info, and plain local builds report "(devel)".
package version

import (
	"runtime/debug"
	"strings"
)

// ldflagsVersion is set at link time:
// -ldflags "-X github.com/ozzono/daedalus/internal/version.ldflagsVersion=v1.2.3"
var ldflagsVersion string

// ldflagsBuildTime is set at link time by `make build` (the wall-clock
// moment of the build); plain `go build`/`go install` leave it empty and
// BuildTime falls back to the VCS stamp's commit time.
var ldflagsBuildTime string

// String returns the CLI's version: the ldflags-injected value when set,
// otherwise the module version Go recorded at build time, falling back to
// "(devel)" for local builds.
func String() string {
	if v := strings.TrimSpace(ldflagsVersion); v != "" {
		return v
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if v := bi.Main.Version; v != "" && v != "(devel)" {
			return v
		}
	}
	return "(devel)"
}

// vcsSetting returns one VCS stamping setting from the build info (""
// unstamped or no build info).
func vcsSetting(key string) string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, s := range bi.Settings {
		if s.Key == key {
			return s.Value
		}
	}
	return ""
}

// Commit returns the git revision the binary was built from (go build's
// VCS stamping — vcs.revision, present for builds inside a checkout with
// -buildvcs on, the default) or "" for an unstamped build. ponytail:
// commit-grained — a rebuild from an uncommitted tree reports the same
// revision (vcs.modified is deliberately unread), so the staleness
// comparison cannot see a dirty-tree rebuild.
func Commit() string {
	return vcsSetting("vcs.revision")
}

// BuildTime returns when the binary was built: the ldflags-injected stamp
// (`make build`) when set, else the VCS stamp's commit time (vcs.time) —
// the closest a plain go build carries — or "" when neither exists.
func BuildTime() string {
	if t := strings.TrimSpace(ldflagsBuildTime); t != "" {
		return t
	}
	return vcsSetting("vcs.time")
}
