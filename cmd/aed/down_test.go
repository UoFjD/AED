package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

func TestWaitForDaemonStopRequiresLockRelease(t *testing.T) {
	dir := t.TempDir()
	paths := config.Paths{
		LockFile: filepath.Join(dir, "lock"),
		RunSock:  filepath.Join(dir, "run.sock"),
	}
	lock, err := daemon.AcquireInstanceLock(paths.LockFile)
	if err != nil {
		t.Fatalf("acquire instance lock: %v", err)
	}

	// run.sock is unavailable; a held flock must still prevent down from
	// reporting the instance stopped.
	if err := waitForDaemonStop(paths, 60*time.Millisecond); err == nil {
		t.Fatal("waitForDaemonStop succeeded while instance lock was still held and socket unavailable")
	}

	if err := lock.Release(); err != nil {
		t.Fatalf("release instance lock: %v", err)
	}
	if err := waitForDaemonStop(paths, time.Second); err != nil {
		t.Fatalf("waitForDaemonStop failed after lock release: %v", err)
	}
}
