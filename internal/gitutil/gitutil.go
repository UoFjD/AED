package gitutil

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/aed-runtime/aed/internal/store"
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

func runGit(ctx context.Context, runner Runner, host, worktreePath string, sshArgs []string, gitArgs ...string) (string, error) {
	if host == "" || host == "local" {
		args := append([]string{"-C", worktreePath}, gitArgs...)
		return runner.Run(ctx, "", "git", args...)
	}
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
	args := make([]string, 0, len(sshArgs)+2)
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
	wtRoot := filepath.Join(repoRoot, ".aed", "worktrees")
	if err := os.MkdirAll(wtRoot, 0o755); err != nil {
		return "", "", fmt.Errorf("mkdir worktrees: %w", err)
	}
	wtPath := filepath.Join(wtRoot, agentID)
	branch := "aed/" + agentID

	// If worktree already exists, reuse it idempotently.
	if _, err := os.Stat(filepath.Join(wtPath, ".git")); err == nil {
		return wtPath, branch, nil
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

func RemoveWorktree(ctx context.Context, repoRoot, agentID string) error {
	wtPath := filepath.Join(repoRoot, ".aed", "worktrees", agentID)
	if _, err := os.Stat(wtPath); os.IsNotExist(err) {
		return nil
	}
	_, err := runGit(ctx, defaultRunner, "local", repoRoot, nil, "worktree", "remove", "--force", wtPath)
	return err
}
