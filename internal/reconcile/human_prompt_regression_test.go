package reconcile_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func TestHumanACPInboxMasterDedicatedOnceWithBroadWatchAndRoleSwitch(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "#", Wake: true}},
		},
		"lsu": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "#", Wake: true}},
		},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	// Simulate the previous master being busy so the human prompt must queue.
	if err := st.UpdateAgentState(ctx, "arch", "running"); err != nil {
		t.Fatal(err)
	}

	type promptResult struct {
		out *reconcile.TurnOutput
		err error
	}
	promptDone := make(chan promptResult, 1)
	go func() {
		out, err := rec.QueueHumanPrompt(ctx, "hello after switch", nil)
		promptDone <- promptResult{out, err}
	}()

	// Wait for the committed human:acp event, then pivot to the available holder.
	var humanSeq int64
	waitFor(t, 3*time.Second, "human:acp event committed", func() bool {
		evs, _ := st.ListEventsSince(ctx, "inbox/master", 0, 20)
		for _, ev := range evs {
			if ev.Sender == "human:acp" {
				humanSeq = ev.Seq
				return true
			}
		}
		return false
	})
	if _, err := st.ForceSetMaster(ctx, "lsu"); err != nil {
		t.Fatal(err)
	}

	select {
	case res := <-promptDone:
		if res.err != nil {
			t.Fatalf("QueueHumanPrompt: %v", res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued prompt was not preserved across role switch")
	}

	if got := runner.turnCount("lsu"); got != 1 {
		t.Fatalf("lsu turns = %d, want 1 dedicated human prompt turn", got)
	}
	lsuInput := runner.inputsFor("lsu")[0]
	if !strings.Contains(lsuInput.Prompt, `type="human_prompt"`) || !strings.Contains(lsuInput.Prompt, "hello after switch") {
		t.Fatalf("lsu turn was not the dedicated human prompt:\n%s", lsuInput.Prompt)
	}

	// Restore the previous master and ensure the human:acp event never becomes an
	// ordinary subscription wake there after the dedicated prompt/role switch.
	if err := st.UpdateAgentState(ctx, "arch", "idle"); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()
	waitFor(t, 3*time.Second, "arch evaluated human event", func() bool {
		ag, err := st.GetAgent(ctx, "arch")
		return err == nil && ag.LastWakeEvalSeq >= humanSeq
	})
	if got := runner.turnCount("arch"); got != 0 {
		t.Fatalf("arch turns = %d, want 0 (no duplicate human wake)", got)
	}

	// Event audit record is preserved.
	evs, err := st.GetEventsBySeqs(ctx, []int64{humanSeq})
	if err != nil || len(evs) != 1 || evs[0].Sender != "human:acp" || evs[0].Topic != "inbox/master" {
		t.Fatalf("human:acp audit event missing: %+v err=%v", evs, err)
	}
}

func TestQueueHumanPromptMasterFaultStopsPromptPromptly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(context.Context, *store.Store) error
		want    string
	}{
		{
			name: "fault",
			prepare: func(ctx context.Context, st *store.Store) error {
				return st.UpdateAgentState(ctx, "arch", "fault")
			},
			want: "fault",
		},
		{
			name: "stopped",
			prepare: func(ctx context.Context, st *store.Store) error {
				return st.UpdateAgentState(ctx, "arch", "stopped")
			},
			want: "stopped",
		},
		{
			name: "no-holder-agent",
			prepare: func(ctx context.Context, st *store.Store) error {
				_, err := st.ForceSetMaster(ctx, "ghost")
				return err
			},
			want: "no eligible master",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agents := map[string]config.AgentConfig{
				"arch": {Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}}},
			}
			st, _, rec, runner := setupReconcilerEnv(t, 20, agents)
			ctx := context.Background()
			if err := tc.prepare(ctx, st); err != nil {
				t.Fatal(err)
			}

			reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			_, err := rec.QueueHumanPrompt(reqCtx, "should fail", nil)
			if err == nil {
				t.Fatal("QueueHumanPrompt succeeded with no eligible master")
			}
			if reqCtx.Err() != nil {
				t.Fatalf("QueueHumanPrompt waited for context timeout instead of failing promptly: %v", err)
			}
			if !strings.Contains(err.Error(), "no eligible master") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want clear %q reason", err, tc.want)
			}
			if got := runner.turnCount("arch"); got != 0 {
				t.Fatalf("arch ran %d turns, want 0", got)
			}
			evs, err := st.ListEventsSince(ctx, "inbox/master", 0, 10)
			if err != nil || len(evs) != 1 || evs[0].Sender != "human:acp" {
				t.Fatalf("event audit record missing after rejected prompt: %+v err=%v", evs, err)
			}
		})
	}
}

func TestQueueHumanPromptFailsWhenRunningMasterBecomesFault(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}}},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if once.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"bg":1}`,
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	type result struct {
		_   *reconcile.TurnOutput
		err error
	}
	done := make(chan result, 1)
	go func() {
		_, err := rec.QueueHumanPrompt(ctx, "queued then fault", nil)
		done <- result{err: err}
	}()
	waitFor(t, 3*time.Second, "queued human:acp event committed", func() bool {
		evs, _ := st.ListEventsSince(ctx, "inbox/master", 0, 10)
		for _, ev := range evs {
			if ev.Sender == "human:acp" {
				return true
			}
		}
		return false
	})

	if err := st.UpdateAgentState(ctx, "arch", "fault"); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()

	select {
	case res := <-done:
		if res.err == nil {
			t.Fatal("queued prompt succeeded after master became fault")
		}
		if !strings.Contains(res.err.Error(), "fault") || !strings.Contains(res.err.Error(), "no eligible master") {
			t.Fatalf("unclear queued failure error: %v", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued prompt did not fail promptly after master became fault")
	}
	close(release)
	waitFor(t, 3*time.Second, "background turn finished", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		return !running
	})
	if got := runner.turnCount("arch"); got != 1 {
		t.Fatalf("arch turns = %d, want only the background turn", got)
	}
}

func TestQueueHumanPromptCancellationRemovesQueuedRequest(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}}},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	var once atomic.Bool
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if once.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"bg":1}`,
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	reqCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := rec.QueueHumanPrompt(reqCtx, "cancel queued", nil)
		done <- err
	}()
	var humanSeq int64
	waitFor(t, 3*time.Second, "queued human:acp event committed", func() bool {
		evs, _ := st.ListEventsSince(ctx, "inbox/master", 0, 10)
		for _, ev := range evs {
			if ev.Sender == "human:acp" {
				humanSeq = ev.Seq
				return true
			}
		}
		return false
	})
	cancel()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("cancelled queued prompt err = %v, want context canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled queued prompt did not return")
	}

	close(release)
	waitFor(t, 3*time.Second, "background turn finished", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		return !running
	})
	rec.TriggerReconcile()
	waitFor(t, 3*time.Second, "human event evaluated", func() bool {
		ag, err := st.GetAgent(ctx, "arch")
		return err == nil && ag.LastWakeEvalSeq >= humanSeq
	})
	if got := runner.turnCount("arch"); got != 1 {
		t.Fatalf("arch turns = %d, cancelled queued prompt must not run later", got)
	}
	// Audit event remains even though the queued RPC was cancelled.
	evs, err := st.GetEventsBySeqs(ctx, []int64{humanSeq})
	if err != nil || len(evs) != 1 {
		t.Fatalf("audit event missing after queue cancel: %+v err=%v", evs, err)
	}
}

func TestCancelMasterTurnOnlyCancelsMasterAndDetachKeepsRunning(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch":   {Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}}},
		"worker": {Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/worker", Wake: true}}},
	}
	_, hb, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	archStarted := make(chan struct{})
	workerStarted := make(chan struct{})
	workerRelease := make(chan struct{})
	var archCanceled, workerCanceled atomic.Bool
	var archOnce, workerOnce atomic.Bool
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		switch in.AgentID {
		case "arch":
			if archOnce.CompareAndSwap(false, true) {
				close(archStarted)
				<-ctx.Done()
				archCanceled.Store(true)
				return nil, ctx.Err()
			}
		case "worker":
			if workerOnce.CompareAndSwap(false, true) {
				close(workerStarted)
				select {
				case <-ctx.Done():
					workerCanceled.Store(true)
					return nil, ctx.Err()
				case <-workerRelease:
				}
			}
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{Topic: "inbox/worker", Sender: "human:cli", PayloadJSON: `{"w":1}`}); err != nil {
		t.Fatal(err)
	}
	if _, err := hb.Ingress(ctx, hub.IngressRequest{Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"a":1}`}); err != nil {
		t.Fatal(err)
	}
	<-archStarted
	<-workerStarted

	if err := rec.CancelMasterTurn(ctx); err != nil {
		t.Fatalf("CancelMasterTurn: %v", err)
	}
	waitFor(t, 2*time.Second, "master turn cancelled", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		return !running && archCanceled.Load()
	})
	if workerCanceled.Load() {
		t.Fatal("CancelMasterTurn cancelled a background worker")
	}
	if _, _, _, running := rec.ActiveTurn("worker"); !running {
		t.Fatal("background worker is no longer running")
	}
	close(workerRelease)
	waitFor(t, 2*time.Second, "worker turn finished", func() bool {
		_, _, _, running := rec.ActiveTurn("worker")
		return !running
	})

	// A detached human prompt RPC context must not cancel an already-running human turn.
	promptStarted := make(chan struct{})
	promptRelease := make(chan struct{})
	var promptOnce atomic.Bool
	var promptCanceled atomic.Bool
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if promptOnce.CompareAndSwap(false, true) {
			close(promptStarted)
			select {
			case <-ctx.Done():
				promptCanceled.Store(true)
				return nil, ctx.Err()
			case <-promptRelease:
				return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
			}
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}
	reqCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := rec.QueueHumanPrompt(reqCtx, "running work", nil)
		done <- err
	}()
	<-promptStarted
	cancel()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("detached prompt err = %v, want context canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("detached prompt RPC did not return")
	}
	if _, _, _, running := rec.ActiveTurn("arch"); !running {
		t.Fatal("frontend detach cancelled the running master turn")
	}
	if promptCanceled.Load() {
		t.Fatal("frontend detach cancelled the running turn context")
	}
	close(promptRelease)
	waitFor(t, 2*time.Second, "running turn finished after detach", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		return !running
	})
}

func TestCommittedPendingHumanPromptTurnReplaysOnce(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {Subscriptions: []config.SubscriptionConfig{{Filter: "#", Wake: true}}},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	ev, err := st.InsertEvent(ctx, store.Event{
		Topic:           "inbox/master",
		EffectiveTarget: "arch",
		Sender:          "human:acp",
		GroundingTTL:    8,
		PayloadJSON:     `{"prompt":"replay-once"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitWakeTurn(ctx, store.WakeCommitParams{
		AgentID:      "arch",
		TriggerSeqs:  []int64{ev.Seq},
		InheritedTTL: 8,
		WakeType:     "human_prompt",
		HumanPrompt:  "replay-once",
	}); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()
	waitFor(t, 3*time.Second, "pending human_prompt replayed", func() bool {
		return runner.turnCount("arch") >= 1
	})
	waitFor(t, 3*time.Second, "replayed turn and scan completed", func() bool {
		_, _, _, running := rec.ActiveTurn("arch")
		ag, err := st.GetAgent(ctx, "arch")
		return !running && err == nil && ag.LastWakeEvalSeq >= ev.Seq
	})
	rec.TriggerReconcile()
	// Another reconciliation pass must not replay or rediscover the turn.
	waitFor(t, 2*time.Second, "extra reconciliation completed", func() bool {
		ag, err := st.GetAgent(ctx, "arch")
		return err == nil && ag.LastWakeEvalSeq >= ev.Seq
	})
	if got := runner.turnCount("arch"); got != 1 {
		t.Fatalf("arch turns = %d, want exactly 1 replay", got)
	}
	inputs := runner.inputsFor("arch")
	if !strings.Contains(inputs[0].Prompt, "replay-once") || !strings.Contains(inputs[0].Prompt, `type="human_prompt"`) {
		t.Fatalf("replayed turn prompt mismatch:\n%s", inputs[0].Prompt)
	}
	_ = json.Marshal
}
