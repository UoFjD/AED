package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type acpPromptTestRunner struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once

	mu      sync.Mutex
	prompts []string
}

func (r *acpPromptTestRunner) RunTurn(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
	r.mu.Lock()
	r.prompts = append(r.prompts, in.Prompt)
	r.mu.Unlock()
	r.once.Do(func() { close(r.started) })
	select {
	case <-r.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
}

func (r *acpPromptTestRunner) CancelTurn(ctx context.Context, agentID string) error {
	return nil
}

func (r *acpPromptTestRunner) promptCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.prompts)
}

func waitForACPTest(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestACPPromptDisconnectCancelsQueuedRPCAndPreservesActiveTurn(t *testing.T) {
	ws := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:               "acp-prompt-test",
			WorkspaceAbs:       ws,
			InitialMaster:      "arch",
			MaxGroundingTTL:    8,
			WakeDebounceMS:     10,
			DefaultLeaseTTLSec: 60,
		},
		MQTT: config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Agents: map[string]config.AgentConfig{
			"arch": {
				MaxTurns:      100,
				Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
			},
		},
	}
	ctx := context.Background()
	if err := st.UpsertAgent(ctx, store.Agent{
		ID:           "arch",
		Preset:       "mock",
		Host:         "local",
		WorktreeMode: "shared",
		WorktreePath: ws,
		State:        "idle",
		MaxTurns:     100,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.ApplyWatch(ctx, "arch", cfg.Agents["arch"].Subscriptions, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ForceSetMaster(ctx, "arch"); err != nil {
		t.Fatal(err)
	}
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer hb.Close()

	runner := &acpPromptTestRunner{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(runner.release) }) }
	defer release()

	rec := reconcile.New(cfg, st, hb, runner, nil)
	if err := rec.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer rec.Stop()

	// Occupy the master with a controlled active turn.
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"bg":1}`,
	}); err != nil {
		t.Fatal(err)
	}
	<-runner.started

	sock := filepath.Join(t.TempDir(), "run.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	d := &Daemon{rec: rec}
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	handlerDone := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			close(handlerDone)
			return
		}
		d.handleConn(connCtx, conn, false)
		close(handlerDone)
	}()

	cl, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ucl := cl.(*net.UnixConn)

	req, _ := json.Marshal(map[string]any{
		"method": "acp.prompt",
		"params": map[string]string{"text": "queued prompt"},
	})
	if _, err := ucl.Write(append(req, '\n')); err != nil {
		t.Fatal(err)
	}

	var humanSeq int64
	waitForACPTest(t, 3*time.Second, "queued human:acp event committed", func() bool {
		evs, _ := st.ListEventsSince(ctx, "inbox/master", 0, 10)
		for _, ev := range evs {
			if ev.Sender == "human:acp" {
				humanSeq = ev.Seq
				return true
			}
		}
		return false
	})

	// Peer EOF on the dedicated prompt connection must cancel the queued RPC.
	if err := ucl.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := cl.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(cl)
	if !sc.Scan() {
		t.Fatalf("prompt stream closed without cancellation frame: %v", sc.Err())
	}
	var frame struct {
		Type  string `json:"type"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(sc.Bytes(), &frame); err != nil {
		t.Fatal(err)
	}
	if frame.Type != "error" || !strings.Contains(frame.Error, "context canceled") {
		t.Fatalf("prompt frame = %+v, want cancellation error", frame)
	}
	_ = cl.Close()
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("prompt handler did not exit after disconnect cancellation")
	}

	// The active turn was untouched; releasing it must not start the withdrawn prompt.
	release()
	waitForACPTest(t, 3*time.Second, "active turn finished", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		return !running
	})
	rec.TriggerReconcile()
	if got := runner.promptCount(); got != 1 {
		t.Fatalf("runner prompts = %d, want only the active turn", got)
	}
	evs, err := st.GetEventsBySeqs(ctx, []int64{humanSeq})
	if err != nil || len(evs) != 1 {
		t.Fatalf("audit event missing after disconnect: %+v err=%v", evs, err)
	}
}
