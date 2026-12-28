package daemon_test

import (
	"path/filepath"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

func TestInstanceLockHeldAndIsRunning(t *testing.T) {
	dir := t.TempDir()
	paths := config.Paths{
		LockFile: filepath.Join(dir, "lock"),
		RunSock:  filepath.Join(dir, "run.sock"),
	}

	held, err := daemon.InstanceLockHeld(paths.LockFile)
	if err != nil || held {
		t.Fatalf("missing lock: held=%v err=%v, want false/nil", held, err)
	}
	if daemon.IsRunning(paths) {
		t.Fatal("missing lock must not be reported as running")
	}

	lock, err := daemon.AcquireInstanceLock(paths.LockFile)
	if err != nil {
		t.Fatalf("acquire lock: %v", err)
	}

	held, err = daemon.InstanceLockHeld(paths.LockFile)
	if err != nil || !held {
		t.Fatalf("held lock: held=%v err=%v, want true/nil", held, err)
	}
	if daemon.IsRunning(paths) {
		t.Fatal("held lock without reachable run.sock must not be reported running")
	}

	if err := lock.Release(); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	held, err = daemon.InstanceLockHeld(paths.LockFile)
	if err != nil || held {
		t.Fatalf("released lock: held=%v err=%v, want false/nil", held, err)
	}
}
