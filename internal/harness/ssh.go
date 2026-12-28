package harness

import (
	"fmt"
	"strings"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/gitutil"
)

// BuildSSHCommand constructs the ssh invocation that launches a remote ACP preset
// while reverse-forwarding the host's run.sock to a unique remote Unix socket.
func BuildSSHCommand(ac config.AgentConfig, localRunSock string, preset config.PresetConfig) (string, []string, string) {
	target := strings.TrimPrefix(ac.Host, "ssh://")
	remoteSock := fmt.Sprintf("/tmp/aed-%s-%s.sock", ac.ID, xidHexShort())

	parts := make([]string, 0, 1+len(preset.Args))
	parts = append(parts, gitutil.ShellQuote(preset.Command))
	for _, a := range preset.Args {
		parts = append(parts, gitutil.ShellQuote(a))
	}
	remoteCmd := fmt.Sprintf("trap 'rm -f %s' EXIT INT TERM; cd %s && %s",
		gitutil.ShellQuote(remoteSock), gitutil.ShellQuote(ac.RemoteWorkspace), strings.Join(parts, " "))

	args := gitutil.SSHCommandOptions(ac.SSHArgs, "ExitOnForwardFailure=yes", "StreamLocalBindUnlink=yes")
	args = append(args, "-R", remoteSock+":"+localRunSock)
	args = append(args, ac.SSHArgs...)
	args = append(args, target, remoteCmd)
	return "ssh", args, remoteSock
}

func (p *Pool) SetSSHLauncher(fn func(ac config.AgentConfig, localRunSock string, preset config.PresetConfig) (string, []string, string)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sshLauncher = fn
}
