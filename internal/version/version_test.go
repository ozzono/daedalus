package version

import "testing"

// TestLdflagsVersionWins pins the precedence: an ldflags-injected value (set
// at link time by `make build`) beats the build-info fallback, and stray
// whitespace is trimmed.
func TestLdflagsVersionWins(t *testing.T) {
	old := ldflagsVersion
	defer func() { ldflagsVersion = old }()
	ldflagsVersion = "v9.9.9\n"
	if got := String(); got != "v9.9.9" {
		t.Errorf("String() = %q, want %q", got, "v9.9.9")
	}
}

// TestFallbackNeverEmpty pins the local-build fallback: with no ldflags
// value, String still reports something non-empty ("(devel)" unless Go
// recorded a real module version at build time).
func TestFallbackNeverEmpty(t *testing.T) {
	if ldflagsVersion != "" {
		t.Skip("ldflags value set — fallback not exercised")
	}
	if v := String(); v == "" {
		t.Error(`String() = "", want a non-empty fallback version`)
	}
}

// TestBuildTimeLdflagsWins pins the build-time stamp's precedence: an
// ldflags-injected value (set at link time by `make build`) beats the
// VCS-stamp fallback, and stray whitespace is trimmed.
func TestBuildTimeLdflagsWins(t *testing.T) {
	old := ldflagsBuildTime
	defer func() { ldflagsBuildTime = old }()
	ldflagsBuildTime = " 2026-12-19T11:18:00Z\n"
	if got := BuildTime(); got != "2026-12-19T11:18:00Z" {
		t.Errorf("BuildTime() = %q, want %q", got, "2026-12-19T11:18:00Z")
	}
}

// TestBuildTimeFallsBackToVcsStamp pins the no-ldflags fallback: BuildTime
// reports exactly the VCS stamp's commit time (vcs.time — present on VCS
// stamped builds, empty on a bare test binary), never the empty ldflags
// value.
func TestBuildTimeFallsBackToVcsStamp(t *testing.T) {
	if ldflagsBuildTime != "" {
		t.Skip("ldflags value set — fallback not exercised")
	}
	if got, want := BuildTime(), vcsSetting("vcs.time"); got != want {
		t.Errorf("BuildTime() = %q, want the VCS stamp %q", got, want)
	}
}
