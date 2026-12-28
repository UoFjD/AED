package hub_test

import (
	"context"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func TestHubIngressCallbackSeesCommittedEventWithoutHoldingMutex(t *testing.T) {
	hb, st, _ := newTestHub(t, "")
	ctx := context.Background()

	type observation struct {
		ev    store.Event
		found []store.Event
		err   error
	}
	obsCh := make(chan observation, 1)
	hb.OnIngressEvent(func(ev store.Event) {
		found, err := st.GetEventsBySeqs(ctx, []int64{ev.Seq})
		// Exercise the hub mutex path from inside the callback. If notify
		// held mu while invoking callbacks, this would deadlock.
		_, cancel := hb.SubscribeEvents("bus/callback/#")
		cancel()
		obsCh <- observation{ev: ev, found: found, err: err}
	})

	resultCh := make(chan *hub.IngressResult, 1)
	errCh := make(chan error, 1)
	go func() {
		res, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       "bus/callback/committed",
			Sender:      "ext:test",
			PayloadJSON: `{"ok":true}`,
		})
		if err != nil {
			errCh <- err
			return
		}
		resultCh <- res
	}()

	var obs observation
	select {
	case obs = <-obsCh:
	case <-time.After(5 * time.Second):
		t.Fatal("callback did not complete: likely blocked on hub mutex or ran before ingress finished")
	}
	var res *hub.IngressResult
	select {
	case err := <-errCh:
		t.Fatalf("Ingress: %v", err)
	case res = <-resultCh:
	case <-time.After(5 * time.Second):
		t.Fatal("Ingress did not return after callback completed")
	}
	if obs.err != nil {
		t.Fatalf("read back committed event: %v", obs.err)
	}
	if len(obs.found) != 1 || obs.found[0].Seq != obs.ev.Seq || obs.ev.Seq != res.Event.Seq {
		t.Fatalf("callback saw seq=%d, store=%+v, ingress=%d", obs.ev.Seq, obs.found, res.Event.Seq)
	}
	if obs.found[0].Topic != "bus/callback/committed" || obs.found[0].PayloadJSON != `{"ok":true}` {
		t.Fatalf("unexpected committed event: %+v", obs.found[0])
	}
}

func newBenchHub(b *testing.B) (*hub.Hub, *store.Store, *config.Config) {
	b.Helper()
	ws := b.TempDir()
	b.Setenv("XDG_RUNTIME_DIR", b.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		b.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:            "bench-inst",
			WorkspaceAbs:    ws,
			InitialMaster:   "arch",
			MaxGroundingTTL: 8,
		},
		MQTT: config.MQTTConfig{
			UnixSocket:          true,
			GroundingPrincipals: []string{"ext:*"},
		},
	}
	if _, err := st.ForceSetMaster(context.Background(), "arch"); err != nil {
		b.Fatal(err)
	}
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		b.Fatalf("hub.New: %v", err)
	}
	if err := hb.Start(context.Background()); err != nil {
		b.Fatalf("hub.Start: %v", err)
	}
	b.Cleanup(func() { _ = hb.Close() })
	return hb, st, cfg
}

func BenchmarkHubIngressSaturatedSubscriber(b *testing.B) {
	hb, st, cfg := newBenchHub(b)
	ctx := context.Background()

	// Exercise the real reconcile trigger callback, which is nonblocking.
	reconcile.New(cfg, st, hb, nil, nil)

	sub, cancel := hb.SubscribeEvents("bus/bench/#")
	defer cancel()
	for len(sub) < cap(sub) {
		if _, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       "bus/bench/fill",
			Sender:      "ext:bench",
			PayloadJSON: `{"fill":true}`,
		}); err != nil {
			b.Fatal(err)
		}
	}
	if len(sub) != cap(sub) {
		b.Fatalf("subscriber channel not saturated: len=%d cap=%d", len(sub), cap(sub))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       "bus/bench/saturated",
			Sender:      "ext:bench",
			PayloadJSON: `{"n":1}`,
		}); err != nil {
			b.Fatal(err)
		}
	}
}
