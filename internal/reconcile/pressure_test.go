package reconcile

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func openPressureStore(tb testing.TB) *store.Store {
	tb.Helper()
	st, err := store.Open(filepath.Join(tb.TempDir(), "state.db"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = st.Close() })
	return st
}

func newPressureReconciler(st *store.Store) *Reconciler {
	return &Reconciler{
		cfg:            &config.Config{},
		store:          st,
		baseCtx:        context.Background(),
		trigger:        make(chan struct{}, 1),
		activeTurns:    make(map[string]*activeTurnState),
		debounces:      make(map[string]*pendingDebounce),
		ttlAlerted:     make(map[int64]bool),
		recoveryNotice: make(map[string]int64),
		fastDelay:      50 * time.Millisecond,
		maxWaitCap:     2 * time.Second,
	}
}

func BenchmarkReconcileTickPressure(b *testing.B) {
	b.Run("idle_agents=1", func(b *testing.B) {
		benchIdleAgents(b, 1)
	})
	b.Run("idle_agents=32", func(b *testing.B) {
		benchIdleAgents(b, 32)
	})
	b.Run("masked_backlog=100", func(b *testing.B) {
		benchMaskedBacklog(b, 100)
	})
	b.Run("masked_backlog=10000", func(b *testing.B) {
		benchMaskedBacklog(b, 10000)
	})
}

func benchIdleAgents(b *testing.B, n int) {
	st := openPressureStore(b)
	ctx := context.Background()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("idle-%02d", i)
		if err := st.UpsertAgent(ctx, store.Agent{
			ID: id, Preset: "mock", State: "idle", MaxTurns: 100,
		}); err != nil {
			b.Fatal(err)
		}
	}
	rec := newPressureReconciler(st)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.reconcileOnce()
	}
}

func benchMaskedBacklog(b *testing.B, n int) {
	st := openPressureStore(b)
	ctx := context.Background()
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "a", Preset: "mock", State: "idle", MaxTurns: 100,
	}); err != nil {
		b.Fatal(err)
	}
	masked := true
	if err := st.ApplyWatch(ctx, "a", []config.SubscriptionConfig{{Filter: "bus/#", Wake: true}}, nil, &masked); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if _, err := st.InsertEvent(ctx, store.Event{
			Topic: "bus/x", Sender: "ext:test", GroundingTTL: 8, PayloadJSON: `{}`,
		}); err != nil {
			b.Fatal(err)
		}
	}
	rec := newPressureReconciler(st)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.reconcileOnce()
	}
}

// Sustained matched publishes must not postpone a debounced wake past maxWaitCap.
// synctest supplies the injected tick clock; there are no real sleeps.
func TestSustainedMatchedPublishCannotStarveDebounce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newWatchFixture(t)
		ctx := t.Context()
		if err := f.st.ApplyWatch(ctx, "a", []config.SubscriptionConfig{{Filter: "bus/#", Wake: true}}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := f.st.UpdateAgentState(ctx, "a", "stopped"); err != nil {
			t.Fatal(err)
		}
		f.rec.cfg = &config.Config{Instance: config.InstanceConfig{WakeDebounceMS: 500}}
		f.rec.baseCtx = ctx
		f.rec.fastDelay = 50 * time.Millisecond
		f.rec.maxWaitCap = 2 * time.Second
		f.rec.debounces = make(map[string]*pendingDebounce)

		const tick = 100 * time.Millisecond
		start := time.Now()
		for elapsed := time.Duration(0); elapsed <= 5*time.Second; elapsed += tick {
			if _, err := f.st.InsertEvent(ctx, store.Event{
				Topic: "bus/x", Sender: "ext:test", GroundingTTL: 8, PayloadJSON: `{}`,
			}); err != nil {
				t.Fatal(err)
			}
			ag, err := f.st.GetAgent(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			cand := f.rec.evaluateAgent(ctx, *ag, time.Now().UnixMilli())
			if cand == nil {
				t.Fatal("expected matched subscription candidate")
			}
			f.rec.scheduleDebounce(*cand)
			time.Sleep(tick)
			synctest.Wait()
			if _, pending := f.rec.debounces["a"]; !pending {
				firedAfter := time.Since(start)
				if firedAfter > f.rec.maxWaitCap+tick {
					t.Fatalf("debounce fired at %s, want <= %s", firedAfter, f.rec.maxWaitCap+tick)
				}
				return
			}
		}
		t.Fatalf("debounce starved for over 5s under sustained matched publishes")
	})
}
