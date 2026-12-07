// Copied from krateo-platformops/core-provider@1a52a40d go/core-provider/internal/envtestreap; keep in sync.
// Adapted: no build tag; needAssets skips (fails under CI) when KUBEBUILDER_ASSETS is unset.

package envtestreap

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	childEnv = "KRATEO_ENVTESTREAP_TEST_CHILD" // set: this process is the subject, not the test
	pidsEnv  = "KRATEO_ENVTESTREAP_TEST_PIDS"  // file the subject writes "etcd apiserver" PIDs to

	// reapBound is how long after the subject's death its control plane may
	// still be up: reaper SIGTERM grace (5s) plus one poll plus slack.
	reapBound = 20 * time.Second
)

func needAssets(t *testing.T) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		return
	}
	// Same convention as pkg/scaletozero: skip when the binaries aren't there,
	// except under CI, where a skip would hide that the test never ran.
	msg := "KUBEBUILDER_ASSETS is not set: this test needs envtest's kube-apiserver and etcd " +
		"(export KUBEBUILDER_ASSETS=$(setup-envtest use -p path 1.37.0))"
	if os.Getenv("CI") != "" {
		t.Fatal(msg)
	}
	t.Skip(msg)
}

// TestMain turns the binary into the subject of the death tests when
// childEnv is set (the same env-var dispatch the reaper uses), so no Test
// function exists that skips in a normal run. The subject runs through
// testing.Main so the real -test.timeout alarm is armed: that alarm is the
// death mode under test.
func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "1" {
		os.Exit(m.Run())
	}
	testing.Main(func(string, string) (bool, error) { return true, nil },
		[]testing.InternalTest{{Name: "Subject", F: subject}}, nil, nil)
}

// subject starts an environment through the helper, publishes the PIDs, and
// blocks until it is killed.
func subject(t *testing.T) {
	env := &envtest.Environment{}
	if _, err := Start(env); err != nil {
		t.Fatal(err)
	}
	ts, err := controlPlaneTargets(env)
	if err != nil {
		t.Fatal(err)
	}
	tmp := os.Getenv(pidsEnv) + ".tmp"
	if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%d %d", ts[0].pid, ts[1].pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, os.Getenv(pidsEnv)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Hour)
}

// launchSubject re-execs this test binary as the subject and returns it with
// the etcd and kube-apiserver PIDs it published, verified running.
func launchSubject(t *testing.T, extra ...string) (*exec.Cmd, [2]int) {
	t.Helper()
	needAssets(t)
	pidFile := filepath.Join(t.TempDir(), "pids")
	args := append([]string{"-test.v"}, extra...)
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"=1", pidsEnv+"="+pidFile)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	var pids [2]int
	deadline := time.Now().Add(90 * time.Second)
	for {
		if b, err := os.ReadFile(pidFile); err == nil {
			f := strings.Fields(string(b))
			if len(f) == 2 {
				pids[0], _ = strconv.Atoi(f[0])
				pids[1], _ = strconv.Atoi(f[1])
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("subject never published PIDs; output:\n%s", out.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, pid := range pids {
		if pid <= 1 || !pidAlive(pid) {
			t.Fatalf("control-plane pid %d is not running before the kill: the assertion below would be vacuous", pid)
		}
	}
	t.Cleanup(func() { // never leave this test's own control plane behind, whatever the outcome
		for _, pid := range pids {
			if pidAlive(pid) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	return cmd, pids
}

func waitGone(t *testing.T, pids [2]int, what string) {
	t.Helper()
	deadline := time.Now().Add(reapBound)
	for time.Now().Before(deadline) {
		if !pidAlive(pids[0]) && !pidAlive(pids[1]) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("%s: control plane survived %s (etcd %d alive=%v, kube-apiserver %d alive=%v)",
		what, reapBound, pids[0], pidAlive(pids[0]), pids[1], pidAlive(pids[1]))
}

func TestEnvtestControlPlaneReapedAfterSIGKILL(t *testing.T) {
	cmd, pids := launchSubject(t)
	by := bystander(t)
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	waitGone(t, pids, "after SIGKILL of the test binary")
	if !pidAlive(by.Process.Pid) {
		t.Fatal("the reaper killed a process that is not this environment's control plane")
	}
}

func TestEnvtestControlPlaneReapedAfterTimeout(t *testing.T) {
	// -test.timeout is the alarm that panics and exits without running any
	// deferred Stop or TestMain cleanup.
	cmd, pids := launchSubject(t, "-test.timeout=25s")
	by := bystander(t)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("subject exited cleanly; the -timeout alarm did not fire")
		}
	case <-time.After(60 * time.Second):
		t.Fatal("subject outlived its -test.timeout")
	}
	waitGone(t, pids, "after the -timeout death of the test binary")
	if !pidAlive(by.Process.Pid) {
		t.Fatal("the reaper killed a process that is not this environment's control plane")
	}
}

// TestEnvtestPIDsResolveAndReaperExitsOnStop pins that the control-plane
// processes are identified (direct children of this process, found through
// the exported DataDir/CertDir) at the pinned controller-runtime, and that a
// normal Stop leaves no reaper behind.
func TestEnvtestPIDsResolveAndReaperExitsOnStop(t *testing.T) {
	needAssets(t)
	env := &envtest.Environment{}
	if _, err := Start(env); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() }) // a failed assertion below must not leak the control plane
	ts, err := controlPlaneTargets(env)
	if err != nil {
		t.Fatal(err)
	}
	if len(ts) != 2 || ts[0].pid == ts[1].pid {
		t.Fatalf("want two distinct control-plane PIDs, got %v", ts)
	}
	pids := []int{ts[0].pid, ts[1].pid}
	for _, pid := range pids {
		out, err := exec.Command("ps", "-o", "ppid=", "-p", strconv.Itoa(pid)).Output()
		if err != nil || strings.TrimSpace(string(out)) != strconv.Itoa(os.Getpid()) {
			t.Fatalf("pid %d is not a child of this test process (ppid %q, err %v)", pid, out, err)
		}
	}
	v, ok := reapers.Load(env)
	if !ok {
		t.Fatal("Start did not register a reaper")
	}
	rpid := v.(*reaper).pid
	if !pidAlive(rpid) {
		t.Fatal("reaper is not running after Start")
	}
	if err := Stop(env); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for pidAlive(rpid) {
		if time.Now().After(deadline) {
			t.Fatalf("reaper pid %d still running 10s after a normal Stop: it would become an orphan", rpid)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, pid := range pids {
		if pidAlive(pid) {
			t.Fatalf("control-plane pid %d still running after Stop", pid)
		}
	}
}

// TestEnvtestTwoEnvsOnlyOwnReaped: two environments in one test process, each
// with its own reaper. Releasing A's reaper without stopping A (what a death
// of the test process does to every reaper at once) must terminate A's
// etcd and kube-apiserver and leave B's untouched: each reaper acts only on
// its own environment's processes, though all of them are children of the
// same process.
func TestEnvtestTwoEnvsOnlyOwnReaped(t *testing.T) {
	needAssets(t)
	var envs [2]*envtest.Environment
	var ts [2][]target
	for i := range envs {
		envs[i] = &envtest.Environment{}
		if _, err := Start(envs[i]); err != nil {
			t.Fatal(err)
		}
		env := envs[i]
		t.Cleanup(func() { _ = Stop(env) })
		var err error
		if ts[i], err = controlPlaneTargets(env); err != nil || len(ts[i]) != 2 {
			t.Fatalf("env %d: targets %v, err %v", i, ts[i], err)
		}
	}
	for _, a := range ts[0] {
		for _, b := range ts[1] {
			if a.pid == b.pid {
				t.Fatalf("both environments resolved to pid %d", a.pid)
			}
		}
	}
	v, ok := reapers.Load(envs[0])
	if !ok {
		t.Fatal("Start did not register a reaper")
	}
	if err := v.(*reaper).w.Close(); err != nil { // A's "test process died"
		t.Fatal(err)
	}
	deadline := time.Now().Add(reapBound)
	for pidAlive(ts[0][0].pid) || pidAlive(ts[0][1].pid) {
		if time.Now().After(deadline) {
			t.Fatalf("environment A survived its reaper (etcd %d, apiserver %d)", ts[0][0].pid, ts[0][1].pid)
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, b := range ts[1] {
		if !b.alive() {
			t.Fatalf("environment B's pid %d was killed by A's reaper", b.pid)
		}
	}
	if _, err := controlPlaneTargets(envs[1]); err != nil {
		t.Fatalf("environment B no longer resolves: %v", err)
	}
}
