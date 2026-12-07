// Copied from krateo-platformops/core-provider@1a52a40d go/core-provider/internal/envtestreap; keep in sync.

// Package envtestreap starts an envtest.Environment and guarantees that its
// kube-apiserver and etcd do not outlive the test binary, whatever kills it.
//
// A defer, t.Cleanup or TestMain cleanup covers a normal return, but not
// SIGKILL, a `-timeout` alarm (the runtime panics and exits without running
// any deferred function) or a crash, and macOS has no parent-death signal.
// So Start also spawns a reaper: a re-exec of the test binary itself, in its
// own session, holding the read end of a pipe whose write end only the test
// process holds. The kernel closes that write end however the test process
// dies; the reaper reads EOF and terminates exactly the control-plane PIDs of
// the one environment it was started for. It exits on its own once those PIDs
// are gone (a normal Stop included), so it does not become an orphan itself.
//
// The reaper never matches processes by name. It acts only on the direct
// children of the test process that carry this environment's own unique
// data-dir / cert-dir argument, and only while the
// process start time still equals the one recorded at Start, so a recycled
// PID is never signalled.
//
// Residual window: the reaper is armed once env.Start returns, so a death
// during the (seconds-long) start itself is not covered.
//
// provider-runtime: every envtest site in this module starts and stops its
// environment with envtestreap.Start and envtestreap.Stop, never env.Start or
// env.Stop directly; TestEverySiteUsesTheHelper fails otherwise. A test run
// killed by SIGKILL or ended by `go test -timeout` then leaves no kube-apiserver
// or etcd behind: the reaper sentinel covers both. The package is internal, so
// it is never API.
package envtestreap

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	modeEnv      = "KRATEO_ENVTEST_REAPER"
	pollInterval = 500 * time.Millisecond
	termGrace    = 5 * time.Second
)

// reaper is the handle to one environment's reaper process.
type reaper struct {
	w   *os.File // write end of its stdin pipe; closing it releases the reaper
	pid int
}

// reapers maps an environment to its reaper.
var reapers sync.Map // *envtest.Environment -> *reaper

func init() {
	// Runs in every test binary that imports this package.
	// It runs during package initialization, before the init of any package that imports it and before TestMain, so the re-exec exits (os.Exit(0)) before any test starts.
	if os.Getenv(modeEnv) == "1" {
		runReaper(os.Stdin, os.Args[1:])
		os.Exit(0)
	}
}

// Start is env.Start plus a reaper for the control-plane processes it started.
func Start(env *envtest.Environment) (*rest.Config, error) {
	cfg, err := env.Start()
	if err != nil {
		return nil, err
	}
	if err := arm(env); err != nil {
		_ = env.Stop()
		return nil, err
	}
	return cfg, nil
}

// Stop is env.Stop, then releases the reaper (which exits at once, killing
// only what Stop failed to stop).
func Stop(env *envtest.Environment) error {
	err := env.Stop()
	if w, ok := reapers.LoadAndDelete(env); ok {
		_ = w.(*reaper).w.Close()
	}
	return err
}

// target is one control-plane process: its PID and the start time it had
// when it was recorded.
type target struct {
	pid   int
	start string
}

func (t target) String() string { return strconv.Itoa(t.pid) + "|" + t.start }

func parseTarget(s string) (target, error) {
	p, st, ok := strings.Cut(s, "|")
	if !ok || st == "" {
		return target{}, fmt.Errorf("bad target %q", s)
	}
	pid, err := strconv.Atoi(p)
	if err != nil || pid <= 1 {
		return target{}, fmt.Errorf("bad pid in target %q", s)
	}
	return target{pid: pid, start: st}, nil
}

// startTime is the process start time as printed by ps, or "" if it is gone.
func startTime(pid int) string {
	out, err := exec.Command("ps", "-o", "lstart=", "-p", strconv.Itoa(pid)).Output() // #nosec G204 -- fixed ps argv; the only variable is an integer PID formatted by strconv
	if err != nil {
		return ""
	}
	return strings.Join(strings.Fields(string(out)), " ")
}

// alive reports whether t is still the same process that was recorded.
func (t target) alive() bool {
	return startTime(t.pid) == t.start
}

func (t target) signal(sig syscall.Signal) {
	if t.alive() {
		_ = syscall.Kill(t.pid, sig)
	}
}

// controlPlaneTargets identifies this environment's own etcd and
// kube-apiserver from public process data only. Right after env.Start they
// are direct children of this process (controller-runtime's process.go:158-170
// execs them directly), and each carries a command-line flag naming a
// directory unique to this environment, populated by Start in an exported
// field: Etcd.DataDir (etcd.go:146, flag --data-dir, etcd.go:205) and
// APIServer.CertDir (apiserver.go:254, flag --cert-dir, apiserver.go:446).
// A sibling environment in the same process has other directories, so it is
// never matched. If a directory is missing, or a match is not unique, this is
// an error and Start fails the test: never a silent no-reaper.
func controlPlaneTargets(env *envtest.Environment) ([]target, error) {
	cp := &env.ControlPlane
	var ts []target
	if cp.Etcd != nil {
		t, err := childWithFlag(os.Getpid(), "--data-dir=", cp.Etcd.DataDir)
		if err != nil {
			return nil, fmt.Errorf("etcd: %w", err)
		}
		ts = append(ts, t)
	}
	if cp.APIServer != nil {
		t, err := childWithFlag(os.Getpid(), "--cert-dir=", cp.APIServer.CertDir)
		if err != nil {
			return nil, fmt.Errorf("kube-apiserver: %w", err)
		}
		ts = append(ts, t)
	}
	return ts, nil
}

// childWithFlag finds the one direct child of parent whose command line has
// the argument flag+dir, and returns it with its start time.
func childWithFlag(parent int, flag, dir string) (target, error) {
	if dir == "" {
		return target{}, fmt.Errorf("the directory for %s is empty after Start", flag)
	}
	want := flag + dir
	out, err := exec.Command("ps", "-ww", "-A", "-o", "pid=,ppid=,lstart=,command=").Output()
	if err != nil {
		return target{}, fmt.Errorf("ps: %w", err)
	}
	var found []target
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 8 { // pid ppid lstart(5) command...
			continue
		}
		pid, err1 := strconv.Atoi(f[0])
		ppid, err2 := strconv.Atoi(f[1])
		if err1 != nil || err2 != nil || ppid != parent {
			continue
		}
		for _, arg := range f[7:] {
			if arg == want {
				found = append(found, target{pid: pid, start: strings.Join(f[2:7], " ")})
				break
			}
		}
	}
	if len(found) != 1 {
		return target{}, fmt.Errorf("want exactly one child of pid %d with argument %q, found %d", parent, want, len(found))
	}
	return found[0], nil
}

func arm(env *envtest.Environment) error {
	ts, err := controlPlaneTargets(env)
	if err != nil {
		return fmt.Errorf("envtestreap: cannot identify the control-plane processes: %w", err)
	}
	if len(ts) == 0 { // UseExistingCluster: nothing was started
		return nil
	}
	args := make([]string, 0, len(ts))
	for _, t := range ts {
		args = append(args, t.String())
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, args...) // #nosec G204 -- re-execs this test binary (os.Executable); its arguments are only "pid|start time" strings of this environment's own etcd and kube-apiserver, built by target.String, never external input
	cmd.Env = append(os.Environ(), modeEnv+"=1")
	cmd.Stdin = r
	cmd.Stdout, cmd.Stderr = nil, nil // /dev/null: must not hold `go test`'s output pipes open
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		return fmt.Errorf("envtestreap: start reaper: %w", err)
	}
	_ = r.Close() // the child holds its own copy; only w keeps the pipe open here
	go func() { _ = cmd.Wait() }()
	reapers.Store(env, &reaper{w: w, pid: cmd.Process.Pid})
	return nil
}

// runReaper blocks until stdin reaches EOF (the test process died or called
// Stop) or every target is gone, then terminates what is left of targets.
func runReaper(stdin io.Reader, raw []string) {
	var ts []target
	for _, s := range raw {
		t, err := parseTarget(s)
		if err != nil {
			return
		}
		ts = append(ts, t)
	}
	eof := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, stdin)
		close(eof)
	}()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-eof:
			terminate(ts)
			return
		case <-tick.C:
			ts = stillAlive(ts)
			if len(ts) == 0 {
				return
			}
		}
	}
}

func stillAlive(ts []target) []target {
	var out []target
	for _, t := range ts {
		if t.alive() {
			out = append(out, t)
		}
	}
	return out
}

// terminate SIGTERMs ts, waits termGrace for them to go, then SIGKILLs any
// that remain. Each signal is sent only to a PID whose start time still
// matches.
func terminate(ts []target) {
	for _, t := range ts {
		t.signal(syscall.SIGTERM)
	}
	deadline := time.Now().Add(termGrace)
	for time.Now().Before(deadline) {
		if ts = stillAlive(ts); len(ts) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, t := range ts {
		t.signal(syscall.SIGKILL)
	}
}
