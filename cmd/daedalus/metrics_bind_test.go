package main

import (
	"net"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ozzono/daedalus/internal/config"
)

// The dashboard listener's bind pins (runMetricsDaemon): the default is
// the all-interface wildcard — the empty bind dials ":port", Go's
// dual-stack wildcard, so the dashboard answers on loopback (127.0.0.1
// and ::1) and the LAN alike — and metrics.bind pins the listener to an
// explicit host (127.0.0.1 the loopback-only posture, 0.0.0.0 the
// all-interface one). Observed through the live daemon: its boot line
// names the resolved address, and the listeners answer (or refuse)
// accordingly.

// freeTCPPort claims an ephemeral port and releases it — the dashboard
// port a daemon-under-test below binds. The usual release race is
// tolerable: the port comes back only if another process claims it in the
// window, which fails the test loudly on the bind.
func freeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("claim an ephemeral port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// lanIPv4 returns a non-loopback IPv4 address of this host — the vantage
// the LAN-facing assertions dial from — or "" when the host has none or
// the enumeration is forbidden (loopback-only sandboxes): those runs pin
// the resolved boot line and the loopback dial alone.
func lanIPv4(t *testing.T) string {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		return ""
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagLoopback != 0 || iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ip, ok := a.(*net.IPNet); ok && ip.IP.To4() != nil && !ip.IP.IsLoopback() {
				return ip.IP.String()
			}
		}
	}
	return ""
}

// dialTCP reports whether addr accepts a connection (refusals and
// unreachable nets are the not-serving answer, not errors).
func dialTCP(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// ipv6Loopback reports whether this host can serve [::1] at all — the
// IPv6 half of the wildcard bind's dual-stack face. A host without IPv6
// refuses every ::1 dial regardless of the bind, so the ::1 assertions
// gate on this instead of testing the host.
func ipv6Loopback(t *testing.T) bool {
	t.Helper()
	l, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		return false
	}
	l.Close()
	return true
}

// runDashUntilServing runs runMetricsDaemon (memory mode — no store, no
// pool) with cfg, waits until the dashboard answers on 127.0.0.1:port,
// runs probe inside the live window — the listener is serving and the
// SIGTERM has not been sent — stops it the way the daemon's lifecycle
// contract does (SIGTERM), and returns its captured boot output. The
// wait-before-kill settles past the daemon's signal registration so the
// term cannot land before the handler exists; a hung stop re-signals
// once before giving up.
func runDashUntilServing(t *testing.T, cfg config.Config, port int, probe func()) string {
	t.Helper()
	useDaemonDir(t)
	done := make(chan string, 1)
	go func() {
		var runErr error
		out := captureStdout(t, func() { runErr = runMetricsDaemon(cfg) })
		if runErr != nil {
			out = "daemon error: " + runErr.Error() + "\n" + out
		}
		done <- out
	}()

	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(10 * time.Second)
	for !dialTCP(addr) {
		if time.Now().After(deadline) {
			syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
			t.Fatalf("the dashboard never answered on %s; daemon output:\n%s", addr, <-done)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // past the daemon's signal.Notify
	probe()
	syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
	for retry := 0; retry < 2; retry++ {
		select {
		case out := <-done:
			return out
		case <-time.After(2 * time.Second):
			syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
		}
	}
	t.Fatal("the daemon ignored SIGTERM")
	return ""
}

// TestRunMetricsDaemonDashboardBind pins the listener's serving posture:
// the unset bind serves all interfaces (the boot line names the bare
// ":port" wildcard, and the vantage points a wildcard listener covers —
// IPv6 loopback and a LAN address of this host — reach it), while an
// explicit metrics.bind pins the listener there: 127.0.0.1 loopback-only
// (the wildcard-only vantages cannot reach it), 0.0.0.0 all-interface
// again.
func TestRunMetricsDaemonDashboardBind(t *testing.T) {
	t.Run("the default serves all interfaces", func(t *testing.T) {
		port := freeTCPPort(t)
		cfg := config.Config{}
		cfg.Metrics.StorageBackend = "memory"
		cfg.Metrics.Port = port

		out := runDashUntilServing(t, cfg, port, func() {
			if ipv6Loopback(t) && !dialTCP(net.JoinHostPort("::1", strconv.Itoa(port))) {
				t.Errorf("the default-bound dashboard refused [::1]:%d — the wildcard default lost its IPv6 face", port)
			}
			if lan := lanIPv4(t); lan != "" && !dialTCP(net.JoinHostPort(lan, strconv.Itoa(port))) {
				t.Errorf("the default-bound dashboard refused %s — the LAN serving did not come back", lan)
			}
		})
		if want := "dashboard :" + strconv.Itoa(port); !strings.Contains(out, want) {
			t.Errorf("daemon boot line =\n%s\nwant the wildcard address %q", out, want)
		}
	})

	t.Run("bind pins loopback only", func(t *testing.T) {
		port := freeTCPPort(t)
		cfg := config.Config{}
		cfg.Metrics.StorageBackend = "memory"
		cfg.Metrics.Port = port
		cfg.Metrics.Bind = "127.0.0.1"

		out := runDashUntilServing(t, cfg, port, func() {
			if dialTCP(net.JoinHostPort("::1", strconv.Itoa(port))) {
				t.Errorf("the 127.0.0.1-pinned dashboard answered [::1]:%d — the pin did not hold", port)
			}
			if lan := lanIPv4(t); lan != "" && dialTCP(net.JoinHostPort(lan, strconv.Itoa(port))) {
				t.Errorf("the 127.0.0.1-pinned dashboard answered on %s — the pin did not hold", lan)
			}
		})
		if want := "dashboard 127.0.0.1:" + strconv.Itoa(port); !strings.Contains(out, want) {
			t.Errorf("daemon boot line =\n%s\nwant the loopback address %q", out, want)
		}
	})

	t.Run("bind pins all-interface serving", func(t *testing.T) {
		port := freeTCPPort(t)
		cfg := config.Config{}
		cfg.Metrics.StorageBackend = "memory"
		cfg.Metrics.Port = port
		cfg.Metrics.Bind = "0.0.0.0"

		out := runDashUntilServing(t, cfg, port, func() {
			if lan := lanIPv4(t); lan != "" && !dialTCP(net.JoinHostPort(lan, strconv.Itoa(port))) {
				t.Errorf("the 0.0.0.0-pinned dashboard refused %s — the LAN serving did not come back", lan)
			}
		})
		if want := "dashboard 0.0.0.0:" + strconv.Itoa(port); !strings.Contains(out, want) {
			t.Errorf("daemon boot line =\n%s\nwant the all-interface address %q", out, want)
		}
	})
}

// TestRunMetricsDaemonBindDiagnosticNamesBothKnobs pins the listen
// failure's diagnostic: it names the resolved address and points at the
// two knobs that configure it — the port-collision case an operator can
// fix from the message alone.
func TestRunMetricsDaemonBindDiagnosticNamesBothKnobs(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hold a port: %v", err)
	}
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port

	cfg := config.Config{}
	cfg.Metrics.StorageBackend = "memory"
	cfg.Metrics.Port = port
	cfg.Metrics.Bind = "127.0.0.1"

	useDaemonDir(t)
	errCh := make(chan error, 1)
	go func() { errCh <- runMetricsDaemon(cfg) }()
	select {
	case err := <-errCh:
		msg := err.Error()
		for _, want := range []string{"127.0.0.1:" + strconv.Itoa(port), "metrics.port", "metrics.bind"} {
			if !strings.Contains(msg, want) {
				t.Errorf("listen error %q does not name %q", msg, want)
			}
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runMetricsDaemon never returned on a held port")
	}
}
