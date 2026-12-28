package gitutil_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/gitutil"
)

func testSSHOptionValues(args []string) map[string][]string {
	values := make(map[string][]string)
	for i := 0; i < len(args); i++ {
		var opt string
		if args[i] == "-o" && i+1 < len(args) {
			i++
			opt = args[i]
		} else if strings.HasPrefix(args[i], "-o") && len(args[i]) > 2 {
			opt = args[i][2:]
		} else {
			continue
		}
		key, val, _ := strings.Cut(opt, "=")
		key = strings.ToLower(strings.TrimSpace(key))
		values[key] = append(values[key], val)
	}
	return values
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	run("config", "user.name", "Test")
	run("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "hello.txt")
	run("commit", "-m", "init")
	return dir
}

func TestSampleAnchorAndCheckCleanDetectsTrackedAndUntracked(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)

	anchor, err := gitutil.SampleAnchor(ctx, "local", repo, nil)
	if err != nil {
		t.Fatalf("SampleAnchor failed: %v", err)
	}
	if anchor.Host != "local" || anchor.Branch != "main" || len(anchor.HeadSHA) < 7 || anchor.DirtyCount != 0 {
		t.Fatalf("unexpected clean anchor: %+v", anchor)
	}

	dirty, err := gitutil.CheckClean(ctx, "local", repo, nil)
	if err != nil || len(dirty) != 0 {
		t.Fatalf("expected clean repo, got dirty=%v err=%v", dirty, err)
	}

	// Untracked file must be caught
	if err := os.WriteFile(filepath.Join(repo, "untracked.sv"), []byte("module a; endmodule\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dirty, err = gitutil.CheckClean(ctx, "local", repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirty) != 1 || dirty[0] != "untracked.sv" {
		t.Fatalf("expected [untracked.sv], got %v", dirty)
	}

	// Modified tracked file must also be caught
	if err := os.WriteFile(filepath.Join(repo, "hello.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	anchor2, err := gitutil.SampleAnchor(ctx, "local", repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	if anchor2.DirtyCount != 2 {
		t.Fatalf("DirtyCount = %d, want 2", anchor2.DirtyCount)
	}
}

func TestWorktreeCreateAndRemovePreservesBranch(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)

	wtPath, branch, err := gitutil.CreateWorktree(ctx, repo, "lsu")
	if err != nil {
		t.Fatalf("CreateWorktree failed: %v", err)
	}
	if branch != "aed/lsu" {
		t.Fatalf("branch = %q, want aed/lsu", branch)
	}
	if _, err := os.Stat(filepath.Join(wtPath, "hello.txt")); err != nil {
		t.Fatalf("worktree missing tracked file: %v", err)
	}

	// Idempotent re-create when already present
	wtPath2, branch2, err := gitutil.CreateWorktree(ctx, repo, "lsu")
	if err != nil || wtPath2 != wtPath || branch2 != branch {
		t.Fatalf("idempotent CreateWorktree failed: %q %q %v", wtPath2, branch2, err)
	}

	// Remove worktree, verify directory gone but branch aed/lsu preserved
	if err := gitutil.RemoveWorktree(ctx, repo, "lsu"); err != nil {
		t.Fatalf("RemoveWorktree failed: %v", err)
	}
	if _, err := os.Stat(wtPath); !os.IsNotExist(err) {
		t.Fatalf("expected worktree dir to be removed, stat err = %v", err)
	}
	out, err := exec.Command("git", "-C", repo, "branch", "--list", "aed/lsu").CombinedOutput()
	if err != nil || !strings.Contains(string(out), "aed/lsu") {
		t.Fatalf("expected branch aed/lsu to be preserved, got %q (err=%v)", string(out), err)
	}
}

func TestRemoteSSHGitRunnerBuildsSSHInvocation(t *testing.T) {
	var gotName string
	var gotArgs []string
	runner := gitutil.FuncRunner(func(ctx context.Context, dir, name string, args ...string) (string, error) {
		gotName = name
		gotArgs = append([]string(nil), args...)
		return "?? rtl/new.sv\n", nil
	})
	dirty, err := gitutil.CheckCleanWithRunner(context.Background(), runner, "ssh://user@fpga-vm", "/work/ffff cpu", []string{"-p", "2222"})
	if err != nil {
		t.Fatalf("CheckCleanWithRunner failed: %v", err)
	}
	if gotName != "ssh" {
		t.Fatalf("command = %q, want ssh", gotName)
	}
	joined := strings.Join(gotArgs, " ")
	if !strings.Contains(joined, "-p 2222 user@fpga-vm") || !strings.Contains(joined, "git -C '/work/ffff cpu' status --porcelain") {
		t.Fatalf("unexpected ssh args: %v", gotArgs)
	}
	if len(dirty) != 1 || dirty[0] != "rtl/new.sv" {
		t.Fatalf("dirty = %v, want [rtl/new.sv]", dirty)
	}
}

func TestRemoteSSHGitBoundedNonInteractiveInvocation(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{name: "no caller deadline", ctx: func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }},
		{name: "longer caller deadline", ctx: func() (context.Context, context.CancelFunc) { return context.WithTimeout(context.Background(), time.Hour) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx()
			defer cancel()
			var gotArgs []string
			var gotDeadline time.Time
			runner := gitutil.FuncRunner(func(ctx context.Context, dir, name string, args ...string) (string, error) {
				gotArgs = append([]string(nil), args...)
				gotDeadline, _ = ctx.Deadline()
				return "?? rtl/new.sv\n", nil
			})
			_, err := gitutil.CheckCleanWithRunner(ctx, runner, "ssh://user@fpga-vm", "/work/ffff cpu",
				[]string{"-o", "BatchMode=yes", "-p", "2222"})
			if err != nil {
				t.Fatalf("CheckCleanWithRunner failed: %v", err)
			}
			if gotDeadline.IsZero() {
				t.Fatal("expected a bounded default context deadline for remote git sampling")
			}
			if until := time.Until(gotDeadline); until <= 0 || until > 30*time.Second {
				t.Fatalf("default remote git deadline is %v away, want (0, 30s]", until)
			}
			opts := testSSHOptionValues(gotArgs)
			if got := opts["batchmode"]; len(got) != 1 || got[0] != "yes" {
				t.Fatalf("BatchMode options = %v, want single [yes]; args=%v", got, gotArgs)
			}
			if got := opts["connecttimeout"]; len(got) != 1 {
				t.Fatalf("ConnectTimeout options = %v, want exactly one; args=%v", got, gotArgs)
			} else if secs, err := strconv.Atoi(got[0]); err != nil || secs <= 0 {
				t.Fatalf("ConnectTimeout = %q, want positive seconds", got[0])
			}
			for _, arg := range gotArgs {
				lower := strings.ToLower(arg)
				if strings.Contains(lower, "stricthostkeychecking") || strings.Contains(lower, "userknownhostsfile") {
					t.Fatalf("remote git ssh disables host key verification: %v", gotArgs)
				}
			}
		})
	}
}

func TestRemoteSSHGitPreservesShorterCallerDeadline(t *testing.T) {
	caller, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	callerDeadline, ok := caller.Deadline()
	if !ok {
		t.Fatal("caller context missing deadline")
	}
	var sawDeadline time.Time
	runner := gitutil.FuncRunner(func(ctx context.Context, dir, name string, args ...string) (string, error) {
		sawDeadline, _ = ctx.Deadline()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
			return "", nil
		}
	})
	start := time.Now()
	_, err := gitutil.CheckCleanWithRunner(caller, runner, "ssh://user@fpga-vm", "/work", nil)
	if err == nil {
		t.Fatal("expected caller deadline cancellation error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("remote git sampling took %v, want cancellation by short caller deadline", elapsed)
	}
	if !sawDeadline.Equal(callerDeadline) {
		t.Fatalf("effective deadline = %v, want caller deadline %v", sawDeadline, callerDeadline)
	}
}
func TestProtectUntrackedWorktree(t *testing.T) {
	c := context.Background()
	r := initTempGitRepo(t)
	p, _, e := gitutil.CreateWorktree(c, r, "demo")
	if e != nil {
		t.Fatal(e)
	}
	f := filepath.Join(p, "draft")
	if e = os.WriteFile(f, []byte("draft"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = gitutil.RemoveWorktree(c, r, "demo"); e == nil {
		t.Fatal("removed dirty worktree")
	}
	if _, e = os.Stat(f); e != nil {
		t.Fatal(e)
	}
	if err := exec.Command("git", "-C", p, "switch", "-c", "other").Run(); err != nil {
		t.Fatal(err)
	}
	if _, _, e = gitutil.CreateWorktree(c, r, "demo"); e == nil {
		t.Fatal("reused wrong branch")
	}
}

func TestRefuseRedirectedWorktreeRoot(t *testing.T) {
	repo := initTempGitRepo(t)
	if err := os.Symlink(t.TempDir(), filepath.Join(repo, ".aed")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := gitutil.CreateWorktree(context.Background(), repo, "worker"); err == nil {
		t.Error("created worktree through redirected root")
	}
}
