package gitutil

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/aed-runtime/aed/internal/store"
)

const (
	defaultSSHConnectTimeoutSeconds = "10"
	defaultRemoteGitTimeout         = 15 * time.Second
)

type Runner interface {
	Run(ctx context.Context, dir, name string, args ...string) (string, error)
}

type FuncRunner func(ctx context.Context, dir, name string, args ...string) (string, error)

func (f FuncRunner) Run(ctx context.Context, dir, name string, args ...string) (string, error) {
	return f(ctx, dir, name, args...)
}

var defaultRunner Runner = FuncRunner(func(ctx context.Context, dir, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var out bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w (%s)", name, strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
})

func ShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// SSHCommandOptions supplies noninteractive defaults without duplicating
// configured -oKey=value or -o "Key value" arguments.
func SSHCommandOptions(args []string, extra ...string) []string {
	seen := map[string]bool{}
	for i := 0; i < len(args); i++ {
		opt, ok := strings.CutPrefix(args[i], "-o")
		if !ok {
			continue
		}
		if opt == "" && i+1 < len(args) {
			i++
			opt = args[i]
		}
		if key := strings.FieldsFunc(opt, func(r rune) bool { return r == '=' || r == ' ' || r == '\t' }); len(key) > 0 {
			seen[strings.ToLower(key[0])] = true
		}
	}
	var out []string
	for _, opt := range append([]string{"BatchMode=yes", "ConnectTimeout=" + defaultSSHConnectTimeoutSeconds}, extra...) {
		key, _, _ := strings.Cut(opt, "=")
		if !seen[strings.ToLower(key)] {
			out = append(out, "-o", opt)
		}
	}
	return out
}

func runGit(ctx context.Context, runner Runner, host, worktreePath string, sshArgs []string, gitArgs ...string) (string, error) {
	if host == "" || host == "local" {
		args := append([]string{"-C", worktreePath}, gitArgs...)
		return runner.Run(ctx, "", "git", args...)
	}
	ctx, cancel := context.WithTimeout(ctx, defaultRemoteGitTimeout)
	defer cancel()
	target := strings.TrimPrefix(host, "ssh://")
	var quoted []string
	quoted = append(quoted, "git", "-C", ShellQuote(worktreePath))
	for _, a := range gitArgs {
		if strings.ContainsAny(a, " \t\n'\"$`\\;&|<>()") {
			quoted = append(quoted, ShellQuote(a))
		} else {
			quoted = append(quoted, a)
		}
	}
	remoteCmd := strings.Join(quoted, " ")
	opts := SSHCommandOptions(sshArgs)
	args := make([]string, 0, len(opts)+len(sshArgs)+2)
	args = append(args, opts...)
	args = append(args, sshArgs...)
	args = append(args, target, remoteCmd)
	return runner.Run(ctx, "", "ssh", args...)
}

func parsePorcelain(out string) []string {
	var files []string
	for _, line := range strings.Split(out, "\n") {
		if len(line) < 4 {
			continue
		}
		path := strings.TrimSpace(line[3:])
		if idx := strings.Index(path, " -> "); idx >= 0 {
			path = strings.TrimSpace(path[idx+4:])
		}
		path = strings.Trim(path, `"`)
		if path != "" && path != ".aed" && !strings.HasPrefix(path, ".aed/") {
			files = append(files, path)
		}
	}
	return files
}

func CheckClean(ctx context.Context, host, worktreePath string, sshArgs []string) ([]string, error) {
	return CheckCleanWithRunner(ctx, defaultRunner, host, worktreePath, sshArgs)
}

func CheckCleanWithRunner(ctx context.Context, runner Runner, host, worktreePath string, sshArgs []string) ([]string, error) {
	out, err := runGit(ctx, runner, host, worktreePath, sshArgs, "status", "--porcelain")
	if err != nil {
		return nil, err
	}
	return parsePorcelain(out), nil
}

func DirtyFiles(ctx context.Context, host, worktreePath string, sshArgs []string) ([]string, error) {
	return CheckClean(ctx, host, worktreePath, sshArgs)
}

func DiffFiles(ctx context.Context, host, worktreePath string, sshArgs []string, fromSHA, toSHA string) ([]string, error) {
	if fromSHA == "" || toSHA == "" || fromSHA == toSHA {
		return nil, nil
	}
	out, err := runGit(ctx, defaultRunner, host, worktreePath, sshArgs, "diff", "--name-only", fromSHA, toSHA)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			files = append(files, line)
		}
	}
	return files, nil
}

func SampleAnchor(ctx context.Context, host, worktreePath string, sshArgs []string) (*store.GitAnchor, error) {
	return SampleAnchorWithRunner(ctx, defaultRunner, host, worktreePath, sshArgs)
}

func SampleAnchorWithRunner(ctx context.Context, runner Runner, host, worktreePath string, sshArgs []string) (*store.GitAnchor, error) {
	if host == "" {
		host = "local"
	}
	branchOut, err := runGit(ctx, runner, host, worktreePath, sshArgs, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		return nil, err
	}
	shaOut, err := runGit(ctx, runner, host, worktreePath, sshArgs, "rev-parse", "--short=7", "HEAD")
	if err != nil {
		return nil, err
	}
	dirty, err := CheckCleanWithRunner(ctx, runner, host, worktreePath, sshArgs)
	if err != nil {
		return nil, err
	}
	return &store.GitAnchor{
		Host:       host,
		Cwd:        worktreePath,
		Branch:     strings.TrimSpace(branchOut),
		HeadSHA:    strings.TrimSpace(shaOut),
		DirtyCount: len(dirty),
	}, nil
}

func CreateWorktree(ctx context.Context, repoRoot, agentID string) (string, string, error) {
	if agentID == "." || filepath.Base(agentID) != agentID || !filepath.IsLocal(agentID) {
		return "", "", fmt.Errorf("invalid worktree name %q", agentID)
	}
	wtRoot := filepath.Join(repoRoot, ".aed", "worktrees")
	for _, dir := range []string{filepath.Dir(wtRoot), wtRoot} {
		if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
			return "", "", err
		}
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return "", "", fmt.Errorf("expected a real directory at %q", dir)
		}
	}
	wtPath := filepath.Join(wtRoot, agentID)
	branch := "aed/" + agentID

	// Only reuse an existing checkout registered to this repo and branch.
	if _, err := os.Lstat(wtPath); err == nil {
		if err := verifyWorktree(ctx, repoRoot, wtPath, branch); err != nil {
			return "", "", err
		}
		return wtPath, branch, nil
	} else if !os.IsNotExist(err) {
		return "", "", err
	}

	// Check if branch already exists; if so attach existing branch, otherwise create new branch from HEAD.
	if _, err := runGit(ctx, defaultRunner, "local", repoRoot, nil, "show-ref", "--verify", "--quiet", "refs/heads/"+branch); err == nil {
		if _, err := runGit(ctx, defaultRunner, "local", repoRoot, nil, "worktree", "add", wtPath, branch); err != nil {
			return "", "", fmt.Errorf("worktree add existing branch: %w", err)
		}
		return wtPath, branch, nil
	}

	if _, err := runGit(ctx, defaultRunner, "local", repoRoot, nil, "worktree", "add", "-b", branch, wtPath, "HEAD"); err != nil {
		return "", "", fmt.Errorf("worktree add: %w", err)
	}
	return wtPath, branch, nil
}

func verifyWorktree(ctx context.Context, repoRoot, path, branch string) error {
	realRoot, err := filepath.EvalSymlinks(repoRoot)
	if err != nil {
		return err
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	if realPath != filepath.Join(realRoot, ".aed", "worktrees", filepath.Base(path)) {
		return fmt.Errorf("unexpected worktree path %q", realPath)
	}
	abs, err := filepath.Abs(realPath)
	if err != nil {
		return err
	}
	list, err := runGit(ctx, defaultRunner, "local", repoRoot, nil, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return err
	}
	for _, record := range strings.Split(list, "\x00\x00") {
		if strings.HasPrefix(record, "worktree "+abs+"\x00") && strings.Contains(record+"\x00", "\x00branch refs/heads/"+branch+"\x00") {
			head, err := runGit(ctx, defaultRunner, "local", path, nil, "symbolic-ref", "HEAD")
			if err == nil && strings.TrimSpace(head) == "refs/heads/"+branch {
				return nil
			}
		}
	}
	return fmt.Errorf("worktree %q does not match registered branch %q", path, branch)
}

// RemoveWorktree is for explicit cleanup only. Agent shutdown never calls it.
func RemoveWorktree(ctx context.Context, repoRoot, agentID string) error {
	wtPath := filepath.Join(repoRoot, ".aed", "worktrees", agentID)
	if _, err := os.Stat(wtPath); os.IsNotExist(err) {
		return nil
	}
	if err := verifyWorktree(ctx, repoRoot, wtPath, "aed/"+agentID); err != nil {
		return err
	}
	dirty, err := runGit(ctx, defaultRunner, "local", wtPath, nil, "status", "--porcelain", "--ignored", "--untracked-files=all")
	if err != nil {
		return err
	}
	if dirty != "" {
		return fmt.Errorf("refusing to remove dirty worktree %q", wtPath)
	}
	_, err = runGit(ctx, defaultRunner, "local", repoRoot, nil, "worktree", "remove", wtPath)
	return err
}
