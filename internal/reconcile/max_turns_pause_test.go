package reconcile_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func addDynamicAgent(t *testing.T, st *store.Store, id, parentID string, maxTurns int, subs []config.SubscriptionConfig) {
	t.Helper()
	ctx := context.Background()
	parent, err := st.GetAgent(ctx, parentID)
	if err != nil {
		t.Fatalf("get parent %s: %v", parentID, err)
	}
	if err := st.UpsertAgent(ctx, store.Agent{
		ID:           id,
		ParentID:     parentID,
		Preset:       "mock",
		Host:         "local",
		WorktreeMode: "shared",
		WorktreePath: parent.WorktreePath,
		State:        "idle",
		MaxTurns:     maxTurns,
		CreatedAt:    time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert dynamic agent %s: %v", id, err)
	}
	if err := st.ApplyWatch(ctx, id, subs, nil, nil); err != nil {
		t.Fatalf("watch dynamic agent %s: %v", id, err)
	}
}

func waitForStaticPause(t *testing.T, st *store.Store, rec *reconcile.Reconciler, agentID string, turnsUsed int) {
	t.Helper()
	waitFor(t, 3*time.Second, fmt.Sprintf("static agent %s paused at %d turns", agentID, turnsUsed), func() bool {
		ag, err := st.GetAgent(context.Background(), agentID)
		if err != nil {
			return false
		}
		_, _, _, running := rec.ActiveTurn(agentID)
		return ag.State == "idle" && ag.TurnsUsed == turnsUsed && !running
	})
}

func TestStaticMaxTurnsKeepsWaitAndQueuedEvents(t *testing.T) {
	for _, armed := range []bool{false, true} {
		t.Run(fmt.Sprintf("wait=%v", armed), func(t *testing.T) {
			ctx := t.Context()
			st, hb, rec, runner := setupReconcilerEnv(t, 20, map[string]config.AgentConfig{
				"arch": {MaxTurns: 1, Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}}},
			})
			var expired atomic.Int32
			rec.SetOnAgentExpired(func(context.Context, store.Agent) { expired.Add(1) })
			runner.mu.Lock()
			runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
				if armed && in.TurnNumber == 1 {
					if err := st.CreateWait(ctx, store.Wait{ID: "w", AgentID: "arch", ArmedAtSeq: in.StartSeq, AnyFilters: []string{"bus/receipt"}, Status: "armed"}); err != nil {
						t.Error(err)
					}
				}
				return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
			}
			runner.mu.Unlock()
			publish := func(topic, body string) {
				if _, err := hb.Ingress(ctx, hub.IngressRequest{Topic: topic, Sender: "human:cli", PayloadJSON: body}); err != nil {
					t.Fatal(err)
				}
			}
			publish("inbox/arch", `"first"`)
			waitForStaticPause(t, st, rec, "arch", 1)
			topic, wake := "inbox/arch", "subscription"
			if armed {
				topic, wake = "bus/receipt", "await_triggered"
			}
			publish(topic, `"queued"`)
			// An exhausted master should reject the frontend promptly. This also
			// drives reconciliation while the normal event remains pending.
			request, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if _, err := rec.QueueHumanPrompt(request, "blocked", nil); err == nil || !strings.Contains(err.Error(), "max_turns") {
				t.Fatalf("human request: %v", err)
			}
			if runner.turnCount("arch") != 1 || expired.Load() != 0 {
				t.Fatal("paused agent ran or expired")
			}
			if armed {
				waits, err := st.ListArmedWaits(ctx, "arch")
				if err != nil || len(waits) != 1 || waits[0].ID != "w" {
					t.Fatalf("wait lost: %v %v", waits, err)
				}
			}
			if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"arch": 1}); err != nil {
				t.Fatal(err)
			}
			rec.TriggerReconcile()
			waitForStaticPause(t, st, rec, "arch", 2)
			in := runner.inputsFor("arch")
			if len(in) != 2 || !strings.Contains(in[1].Prompt, "queued") || !strings.Contains(in[1].Prompt, `type="`+wake+`"`) || expired.Load() != 0 {
				t.Fatalf("delivery after renewal: %+v", in)
			}
			if waits, err := st.ListArmedWaits(ctx, "arch"); err != nil || len(waits) != 0 {
				t.Fatalf("wait still armed: %v %v", waits, err)
			}
		})
	}
}
