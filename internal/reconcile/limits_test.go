package reconcile_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func TestReconcilerMaxConcurrentTurnsDefersSafelyAndEventuallyRuns(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
		"worker": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/worker", Wake: true}},
		},
		"lsu": {},
	}
	st, hb, rec, runner := setupReconcilerEnvInstance(t, 30, agents, func(ic *config.InstanceConfig) {
		ic.MaxConcurrentTurns = 1
	})
	ctx := context.Background()

	var mu sync.Mutex
	active, maxActive := 0, 0
	archStarted := make(chan struct{}, 1)
	unblock := make(chan struct{})
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		if in.AgentID == "arch" && in.TurnNumber == 1 {
			archStarted <- struct{}{}
			select {
			case <-unblock:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"arch_first"}`,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-archStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("initial arch turn did not start")
	}

	if err := st.CreateWait(ctx, store.Wait{
		ID:         "w_limit",
		AgentID:    "lsu",
		ArmedAtSeq: 0,
		AnyFilters: []string{"bus/limit/done"},
		Status:     "armed",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/worker",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"worker_event"}`,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "bus/limit/done",
		Sender:      "ext:test",
		PayloadJSON: `{"event":"lsu_event"}`,
	}); err != nil {
		t.Fatal(err)
	}

	type humanResult struct {
		out *reconcile.TurnOutput
		err error
	}
	humanDone := make(chan humanResult, 1)
	go func() {
		out, err := rec.QueueHumanPrompt(ctx, "human_while_full", nil)
		humanDone <- humanResult{out: out, err: err}
	}()

	// Let fast debounce timers and reconcile ticks run while the only slot is occupied.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		rec.TriggerReconcile()
		time.Sleep(20 * time.Millisecond)
	}

	if got := runner.turnCount("worker"); got != 0 {
		t.Fatalf("worker ran %d turns while concurrent cap was full", got)
	}
	if got := runner.turnCount("lsu"); got != 0 {
		t.Fatalf("lsu ran %d turns while concurrent cap was full", got)
	}
	waits, err := st.ListArmedWaits(ctx, "lsu")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 1 || waits[0].ID != "w_limit" {
		t.Fatalf("armed wait was consumed or lost while deferred: %+v", waits)
	}
	delivered, err := st.ListWakeDeliveredSince(ctx, "worker", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(delivered) != 0 {
		t.Fatalf("deferred wake cursor advanced: delivered=%v", delivered)
	}
	pending, err := st.ListPendingTurns(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("deferred candidates created pending turns: %+v", pending)
	}
	select {
	case r := <-humanDone:
		t.Fatalf("queued human returned while capacity remained full: out=%+v err=%v", r.out, r.err)
	default:
	}

	close(unblock)

	waitFor(t, 3*time.Second, "deferred subscription, await, and human turns to run", func() bool {
		return runner.turnCount("worker") == 1 && runner.turnCount("lsu") == 1 && runner.turnCount("arch") >= 2
	})
	var human humanResult
	select {
	case human = <-humanDone:
	case <-time.After(3 * time.Second):
		t.Fatal("queued human request did not finish after capacity freed")
	}
	if human.err != nil || human.out == nil {
		t.Fatalf("queued human result: out=%+v err=%v", human.out, human.err)
	}
	mu.Lock()
	gotMax := maxActive
	mu.Unlock()
	if gotMax > 1 {
		t.Fatalf("observed %d concurrent turns, want at most 1", gotMax)
	}
	waits, err = st.ListArmedWaits(ctx, "lsu")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 0 {
		t.Fatalf("armed wait still present after capacity freed: %+v", waits)
	}
	if in := runner.inputsFor("worker"); len(in) != 1 || !strings.Contains(in[0].Prompt, "worker_event") {
		t.Fatalf("worker event not delivered after deferral: %+v", in)
	}
	if in := runner.inputsFor("lsu"); len(in) != 1 || !strings.Contains(in[0].Prompt, `type="await_triggered"`) || !strings.Contains(in[0].Prompt, "lsu_event") {
		t.Fatalf("lsu await event not delivered after deferral: %+v", in)
	}
	if in := runner.inputsFor("arch"); len(in) < 2 || !strings.Contains(in[1].Prompt, "human_while_full") {
		t.Fatalf("queued human prompt not delivered after deferral: %+v", in)
	}
}

func TestReconcilerMaxConcurrentTurnsDefersPendingReplay(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
		"pend": {},
	}
	st, hb, rec, runner := setupReconcilerEnvInstance(t, 30, agents, func(ic *config.InstanceConfig) {
		ic.MaxConcurrentTurns = 1
	})
	ctx := context.Background()

	var mu sync.Mutex
	active, maxActive := 0, 0
	archStarted := make(chan struct{}, 1)
	unblock := make(chan struct{})
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		if in.AgentID == "arch" && in.TurnNumber == 1 {
			archStarted <- struct{}{}
			<-unblock
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"hold_slot"}`,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-archStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("arch turn did not start")
	}

	reserved, err := st.CommitWakeTurn(ctx, store.WakeCommitParams{
		AgentID:      "pend",
		WakeType:     "subscription",
		InheritedTTL: 8,
	})
	if err != nil {
		t.Fatalf("CommitWakeTurn pending: %v", err)
	}
	rec.TriggerReconcile()
	time.Sleep(250 * time.Millisecond)

	pending, err := st.ListPendingTurns(ctx, "pend")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != reserved.ID {
		t.Fatalf("pending replay was consumed while capacity full: %+v", pending)
	}
	if got := runner.turnCount("pend"); got != 0 {
		t.Fatalf("pending turn ran %d times while capacity full", got)
	}

	close(unblock)
	waitFor(t, 3*time.Second, "deferred pending turn to run", func() bool {
		return runner.turnCount("pend") == 1
	})
	pending, err = st.ListPendingTurns(ctx, "pend")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending turn still present after replay: %+v", pending)
	}
	mu.Lock()
	gotMax := maxActive
	mu.Unlock()
	if gotMax > 1 {
		t.Fatalf("observed %d concurrent turns, want at most 1", gotMax)
	}
}

func TestReconcilerMaxTotalTurnsCapsPendingRunsAndRefusesHuman(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, hb, rec, runner := setupReconcilerEnvInstance(t, 30, agents, func(ic *config.InstanceConfig) {
		ic.MaxTotalTurns = 2
	})
	ctx := context.Background()

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"turn_one"}`,
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "first turn completed", func() bool {
		ag, err := st.GetAgent(ctx, "arch")
		turns, terr := st.ListTurns(ctx, "arch", 10)
		return err == nil && terr == nil && ag.State == "idle" && ag.TurnsUsed == 1 && len(turns) == 1 && turns[0].Status == "completed"
	})

	// A pending turn reserved before the limit is reached may still run.
	if _, err := st.CommitWakeTurn(ctx, store.WakeCommitParams{
		AgentID:      "arch",
		WakeType:     "subscription",
		InheritedTTL: 8,
	}); err != nil {
		t.Fatalf("CommitWakeTurn pending: %v", err)
	}
	rec.TriggerReconcile()
	waitFor(t, 3*time.Second, "reserved pending turn to run at total limit", func() bool {
		ag, err := st.GetAgent(ctx, "arch")
		pending, perr := st.ListPendingTurns(ctx, "")
		return err == nil && perr == nil && ag.TurnsUsed == 2 && len(pending) == 0
	})

	// New background turns are refused once the durable total is exhausted.
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"over_limit"}`,
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(350 * time.Millisecond)
	if got := runner.turnCount("arch"); got != 2 {
		t.Fatalf("arch ran %d turns, want 2 at max_total_turns", got)
	}

	seqBefore, err := st.LatestSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"refused_one", "refused_two"} {
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		out, err := rec.QueueHumanPrompt(qctx, text, nil)
		cancel()
		if err == nil {
			t.Fatalf("QueueHumanPrompt(%q) succeeded out=%+v after exhaustion", text, out)
		}
		if !strings.Contains(err.Error(), "max_total_turns") || !strings.Contains(err.Error(), "refused") {
			t.Fatalf("QueueHumanPrompt(%q) error = %q, want clear refusal mentioning max_total_turns", text, err.Error())
		}
	}
	seqAfter, err := st.LatestSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if seqAfter != seqBefore {
		t.Fatalf("refused human requests emitted events: seq %d -> %d", seqBefore, seqAfter)
	}
	if got := runner.turnCount("arch"); got != 2 {
		t.Fatalf("arch ran %d turns after refused humans, want 2", got)
	}
}

func TestReconcilerMaxTotalTurnsPersistsAcrossRestart(t *testing.T) {
	ws := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:               "limit-restart",
			WorkspaceAbs:       ws,
			InitialMaster:      "arch",
			MaxGroundingTTL:    8,
			WakeDebounceMS:     30,
			DefaultLeaseTTLSec: 60,
			MaxTotalTurns:      1,
		},
		MQTT: config.MQTTConfig{
			UnixSocket:          true,
			GroundingPrincipals: []string{"ext:*"},
		},
		Agents: map[string]config.AgentConfig{
			"arch": {
				ID:            "arch",
				MaxTurns:      100,
				Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
			},
		},
	}
	ctx := context.Background()

	start := func(seed bool) (*store.Store, *hub.Hub, *reconcile.Reconciler, *scriptRunner, func()) {
		t.Helper()
		st, err := store.Open(paths.StateDB)
		if err != nil {
			t.Fatal(err)
		}
		if seed {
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
		}
		hb, err := hub.New(cfg, st, paths)
		if err != nil {
			t.Fatal(err)
		}
		if err := hb.Start(ctx); err != nil {
			t.Fatal(err)
		}
		runner := &scriptRunner{}
		rec := reconcile.New(cfg, st, hb, runner, nil)
		if err := rec.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return st, hb, rec, runner, func() {
			rec.Stop()
			_ = hb.Close()
			_ = st.Close()
		}
	}

	st1, hb1, _, runner1, stop1 := start(true)
	if _, err := hb1.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"before_restart"}`,
	}); err != nil {
		stop1()
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "turn before restart", func() bool {
		ag, err := st1.GetAgent(ctx, "arch")
		turns, terr := st1.ListTurns(ctx, "arch", 10)
		return err == nil && terr == nil && runner1.turnCount("arch") == 1 && ag.TurnsUsed == 1 && len(turns) == 1 && turns[0].Status == "completed"
	})
	stop1()

	st2, hb2, rec2, runner2, stop2 := start(false)
	defer stop2()
	if _, err := hb2.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"after_restart"}`,
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(350 * time.Millisecond)
	if got := runner2.turnCount("arch"); got != 0 {
		t.Fatalf("persisted max_total_turns allowed %d turns after restart", got)
	}
	turns, err := st2.ListTurns(ctx, "arch", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(turns) != 1 {
		t.Fatalf("durable turns after restart = %d, want 1", len(turns))
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = rec2.QueueHumanPrompt(qctx, "after_restart_human", nil)
	cancel()
	if err == nil || !strings.Contains(err.Error(), "max_total_turns") {
		t.Fatalf("human after restart error = %v, want max_total_turns refusal", err)
	}
}

func TestReconcilerZeroTurnLimitsAreUnlimited(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
		"worker": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/worker", Wake: true}},
		},
	}
	_, hb, _, runner := setupReconcilerEnvInstance(t, 30, agents, nil)
	ctx := context.Background()

	var mu sync.Mutex
	active, maxActive := 0, 0
	unblock := make(chan struct{})
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		<-unblock
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	for _, req := range []struct {
		topic, payload string
	}{
		{"inbox/arch", `{"event":"arch"}`},
		{"inbox/worker", `{"event":"worker"}`},
	} {
		if _, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       req.topic,
			Sender:      "human:cli",
			PayloadJSON: req.payload,
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 2*time.Second, "two concurrent turns with zero limits", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return active == 2
	})
	mu.Lock()
	gotMax := maxActive
	mu.Unlock()
	if gotMax < 2 {
		t.Fatalf("max concurrent active = %d, want at least 2 with zero limit", gotMax)
	}
	close(unblock)
	waitFor(t, 3*time.Second, "initial turns complete", func() bool {
		return runner.turnCount("arch") == 1 && runner.turnCount("worker") == 1
	})

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"event":"arch_again"}`,
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "third total turn with zero limit", func() bool {
		return runner.turnCount("arch") == 2
	})
}
