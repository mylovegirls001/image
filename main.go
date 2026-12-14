// a2b-supervisor: a tiny static supervisor for scratch images.
//
// It replaces start.sh entirely: resolves A2B_* env vars, downloads the a2b
// launcher, starts it, and keeps c alive. No shell, no coreutils needed.
//
// Two modes (A2B_F):
//   - foreground (A2B_F=true/1/yes): run launcher in the foreground, forward
//     signals to it, restart when it exits. Output goes to console + log.
//   - background (default): start launcher (it forks c and exits), then watch
//     the PID file and relaunch c when it dies.
//
// PID 1 duties: reap orphaned grandchildren (c is setsid'd by the launcher and
// reparented to us), and forward SIGTERM/SIGINT to the running child so
// `docker stop` shuts down gracefully.
package main

import (
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	launcherBaseURL = "https://raw.githubusercontent.com/mylovegirls001/VPS-SH/main/app/%s/a2b"
	downloadTimeout = 60 * time.Second
	restartDelay    = 3 * time.Second
	settleDelay     = 8 * time.Second
	pollInterval    = 5 * time.Second
	maxBinarySize   = 32 << 20 // 32 MiB
)

var codeRe = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_-]*$`)

// waitMu serialises child reaping. cmd.Wait() calls wait4 on a specific pid
// while reaper() calls wait4(-1); if both run at once one can reap the child
// the other is waiting for (ECHILD / lost exit status). All child waits must
// hold this lock so the two paths never race.
var waitMu sync.Mutex

// waitChild waits for a process we started directly, serialised with reaper().
func waitChild(cmd *exec.Cmd) error {
	waitMu.Lock()
	defer waitMu.Unlock()
	return cmd.Wait()
}

// logf prints a timestamped line to stdout (docker logs) and appends to logFile.
func logf(logFile string, format string, args ...any) {
	line := fmt.Sprintf("[%s] %s", time.Now().Format("2006-01-02 15:04:05"), fmt.Sprintf(format, args...))
	fmt.Println(line)
	if f, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644); err == nil {
		fmt.Fprintln(f, line)
		f.Close()
	}
}

// workDir picks a writable directory: /tmp/a2b, falling back to /root/a2b.
func workDir() string {
	for _, d := range []string{"/tmp/a2b", "/root/a2b"} {
		if err := os.MkdirAll(d, 0755); err != nil {
			continue
		}
		probe := filepath.Join(d, ".wtest")
		f, err := os.OpenFile(probe, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
		if err == nil {
			f.Close()
			os.Remove(probe)
			return d
		}
	}
	return "/tmp/a2b" // last resort; mkdir may still work
}

// envTrue reports whether v means enabled: true / 1 / yes (case-insensitive).
func envTrue(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "1", "yes":
		return true
	}
	return false
}

// randomCode returns a2b_ + a random 1..30 suffix.
func randomCode() string {
	var b [1]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "a2b_1"
	}
	return "a2b_" + strconv.Itoa(int(b[0])%30+1)
}

// resolveCode validates A2B_CODE, falling back to a random safe name.
func resolveCode(raw string) string {
	if raw != "" && codeRe.MatchString(raw) {
		return raw
	}
	return randomCode()
}

// archDir maps GOARCH to the VPS-SH directory name.
func archDir(arch string) string {
	switch arch {
	case "arm64":
		return "ARM64"
	default:
		return "AMD64"
	}
}

// buildArgs converts A2B_* env vars into the launcher's argv (after argv[0]).
// Order matches start.sh: -f first, then the flags, then --code, then chromium.
func buildArgs(code string) []string {
	args := []string{}
	if envTrue(os.Getenv("A2B_F")) {
		args = append(args, "-f")
	}
	pairs := []struct{ env, flag string }{
		{"A2B_S", "--s"},
		{"A2B_SERVER", "--server"},
		{"A2B_C", "--c"},
		{"A2B_CONFIG", "--config"},
		{"A2B_UP", "--up"},
		{"A2B_DOWN", "--down"},
		{"A2B_DIAL_MODE", "--dial_mode"},
		{"A2B_CC", "--cc"},
		{"A2B_LOG", "--log"},
		{"A2B_TCP_LINKS", "--tcp_links"},
	}
	for _, p := range pairs {
		if v := os.Getenv(p.env); v != "" {
			args = append(args, p.flag, v)
		}
	}
	args = append(args, "--code", code)
	if v := os.Getenv("A2B_CHROME_PARROT"); v != "" {
		args = append(args, "--chrome-parrot="+v)
	}
	return args
}

// downloadLauncher fetches the a2b launcher binary to path, verifying the ELF
// magic. It retries a few times, mirroring curl --retry 3.
func downloadLauncher(path, url string, logFile string) bool {
	for attempt := 1; attempt <= 3; attempt++ {
		client := &http.Client{
			Timeout: downloadTimeout,
			Transport: &http.Transport{
				DialContext: (&net.Dialer{Timeout: 15 * time.Second}).DialContext,
			},
		}
		resp, err := client.Get(url)
		if err != nil {
			logf(logFile, "[ERR] download attempt %d failed: %v", attempt, err)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			logf(logFile, "[ERR] download attempt %d: HTTP %d", attempt, resp.StatusCode)
			resp.Body.Close()
			continue
		}
		buf, err := io.ReadAll(io.LimitReader(resp.Body, maxBinarySize+1))
		resp.Body.Close()
		if err != nil || len(buf) > maxBinarySize {
			logf(logFile, "[ERR] download attempt %d: read failed or too large", attempt)
			continue
		}
		if len(buf) < 4 || buf[0] != 0x7f || buf[1] != 'E' || buf[2] != 'L' || buf[3] != 'F' {
			logf(logFile, "[ERR] download attempt %d: not an ELF binary", attempt)
			continue
		}
		if err := os.WriteFile(path+".tmp", buf, 0755); err != nil {
			logf(logFile, "[ERR] write launcher failed: %v", err)
			continue
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			logf(logFile, "[ERR] rename launcher failed: %v", err)
			continue
		}
		return true
	}
	return false
}

// reaper periodically reaps exited children (WNOHANG). As PID 1, c is
// reparented to us after the launcher forks it and exits; without this, exited
// c processes stay as zombies forever.
func reaper(done <-chan struct{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			waitMu.Lock()
			for {
				var status syscall.WaitStatus
				pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
				if err != nil || pid <= 0 {
					break
				}
			}
			waitMu.Unlock()
		}
	}
}

// isAlive reports whether pid is a live, non-zombie process.
func isAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return false
	}
	// Exclude zombies: /proc/<pid>/stat field 3 is the state. The comm field
	// may contain spaces/parens, so parse after the last ')'.
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err == nil {
		if i := strings.LastIndexByte(string(data), ')'); i >= 0 {
			rest := strings.TrimSpace(string(data)[i+1:])
			fields := strings.Fields(rest)
			if len(fields) > 0 && fields[0] == "Z" {
				return false
			}
		}
	}
	return true
}

// readPID reads the PID file written by the launcher.
func readPID(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0
	}
	return n
}

// currentChild holds the running foreground child so the single signal
// forwarder can always target the latest one (no goroutine leak on restart).
var currentChildMu sync.Mutex
var currentChild *exec.Cmd

func setCurrentChild(cmd *exec.Cmd) {
	currentChildMu.Lock()
	currentChild = cmd
	currentChildMu.Unlock()
}

// signalTask is delivered by the OS signal handler; on SIGTERM/SIGINT we
// forward to the current child and then exit so docker stop completes.
func handleSignals() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		for sig := range ch {
			currentChildMu.Lock()
			cmd := currentChild
			currentChildMu.Unlock()
			if cmd != nil && cmd.Process != nil {
				cmd.Process.Signal(sig)
			}
			// Give the child a moment to shut down, then exit the supervisor.
			time.Sleep(2 * time.Second)
			os.Exit(0)
		}
	}()
}

// runForeground runs the launcher in the foreground, restarting on exit.
// code is the already-resolved match code (must equal the one in args) so the
// log line never disagrees with the --code actually forwarded to c.
func runForeground(launcher string, args []string, logFile, code string) {
	url := fmt.Sprintf(launcherBaseURL, archDir(runtime.GOARCH))
	for {
		// Re-download if the launcher is missing, so an initial download failure
		// can self-heal on restart (matches start.sh foreground path).
		if _, err := os.Stat(launcher); err != nil {
			if !downloadLauncher(launcher, url, logFile) {
				logf(logFile, "[ERR] download failed, retry in 5s")
				time.Sleep(5 * time.Second)
				continue
			}
		}
		logf(logFile, "[OK] launching c in FOREGROUND (code=%s)", code)
		cmd := exec.Command(launcher, args...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			logf(logFile, "[ERR] start launcher: %v", err)
			time.Sleep(restartDelay)
			continue
		}
		setCurrentChild(cmd)
		err := waitChild(cmd)
		setCurrentChild(nil)
		logf(logFile, "[WARN] foreground c exited (err=%v), restarting in 3s...", err)
		time.Sleep(restartDelay)
	}
}

// runBackground starts the launcher (which forks c), then watches the PID file.
func runBackground(launcher string, args []string, logFile, pidFile string) {
	startOnce := func() {
		if _, err := os.Stat(launcher); err != nil {
			url := fmt.Sprintf(launcherBaseURL, archDir(runtime.GOARCH))
			if !downloadLauncher(launcher, url, logFile) {
				logf(logFile, "[ERR] download launcher failed")
				return
			}
		}
		cmd := exec.Command(launcher, args...)
		cmd.Stdout = io.Discard
		cmd.Stderr = io.Discard
		if err := cmd.Start(); err != nil {
			logf(logFile, "[ERR] start launcher: %v", err)
			return
		}
		// The launcher forks c and exits quickly; reap it (serialised with reaper).
		waitChild(cmd)
		pid := readPID(pidFile)
		logf(logFile, "[OK] a2b started (BACKGROUND): pid=%d, log=%s", pid, logFile)
	}

	startOnce()
	time.Sleep(settleDelay)
	logf(logFile, "[OK] keepalive enabled (pid file: %s)", pidFile)
	for {
		pid := readPID(pidFile)
		if isAlive(pid) {
			time.Sleep(pollInterval)
			continue
		}
		logf(logFile, "[WARN] c not running (pid=%d), relaunching a2b...", pid)
		startOnce()
		time.Sleep(settleDelay)
	}
}

func main() {
	handleSignals()

	dir := workDir()
	code := resolveCode(os.Getenv("A2B_CODE"))
	launcher := filepath.Join(dir, code)
	logFile := filepath.Join(dir, code+".log")
	pidFile := filepath.Join(dir, code+".pid")

	// Start the reaper: as PID 1 we must reap orphaned grandchildren.
	reaperDone := make(chan struct{})
	go reaper(reaperDone)
	defer close(reaperDone)

	// Initial download.
	url := fmt.Sprintf(launcherBaseURL, archDir(runtime.GOARCH))
	if _, err := os.Stat(launcher); err != nil {
		if !downloadLauncher(launcher, url, logFile) {
			logf(logFile, "[ERR] initial download failed; keepalive will retry")
		}
	}

	args := buildArgs(code)
	if envTrue(os.Getenv("A2B_F")) {
		runForeground(launcher, args, logFile, code)
	} else {
		runBackground(launcher, args, logFile, pidFile)
	}
}
