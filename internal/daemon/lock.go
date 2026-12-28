package daemon

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aed-runtime/aed/internal/config"
)

type InstanceLock struct {
	file *os.File
	path string
}

func AcquireInstanceLock(lockPath string) (*InstanceLock, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("instance already running (flock %s): %w", lockPath, err)
	}
	_ = f.Truncate(0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	return &InstanceLock{file: f, path: lockPath}, nil
}

func (l *InstanceLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	_ = unix.Flock(int(l.file.Fd()), unix.LOCK_UN)
	return l.file.Close()
}

func IsRunning(paths config.Paths) bool {
	held, err := InstanceLockHeld(paths.LockFile)
	if err != nil || !held {
		return false
	}
	conn, err := net.DialTimeout("unix", paths.RunSock, 500*time.Millisecond)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

type lockProbeState int

const (
	lockProbeMissing lockProbeState = iota
	lockProbeFree
	lockProbeHeld
)

func probeInstanceLock(lockPath string) (lockProbeState, error) {
	f, err := os.OpenFile(lockPath, os.O_RDWR, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return lockProbeMissing, nil
		}
		return lockProbeMissing, fmt.Errorf("open lock file %s: %w", lockPath, err)
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if err == unix.EWOULDBLOCK || err == unix.EAGAIN {
			return lockProbeHeld, nil
		}
		return lockProbeMissing, fmt.Errorf("flock lock file %s: %w", lockPath, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_UN); err != nil {
		return lockProbeMissing, fmt.Errorf("unlock lock file %s: %w", lockPath, err)
	}
	return lockProbeFree, nil
}

// InstanceLockHeld reports whether the instance lock is currently held. A
// missing lock file counts as not held; unexpected lock errors are returned.
func InstanceLockHeld(lockPath string) (bool, error) {
	state, err := probeInstanceLock(lockPath)
	if err != nil {
		return false, err
	}
	return state == lockProbeHeld, nil
}
