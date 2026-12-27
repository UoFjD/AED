package hub

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/mochi-mqtt/server/v2/listeners"
)

func newUnixMQTTListener(sockPath string) (*listeners.UnixSock, error) {
	dir := filepath.Dir(sockPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir mqtt socket dir: %w", err)
	}
	_ = os.Chmod(dir, 0o700)
	_ = os.Remove(sockPath)
	return listeners.NewUnixSock(listeners.Config{
		ID:      "unix",
		Address: sockPath,
	}), nil
}
