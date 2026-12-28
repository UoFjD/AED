package hub_test

import (
	"context"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

func TestHubNotifyTopicMatchExcludesDollarRootWildcard(t *testing.T) {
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
	t.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "hub-topic-test", WorkspaceAbs: ws, MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{GroundingPrincipals: []string{"ext:*"}},
	}
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hb.Close() })
	ctx := context.Background()

	rootCh, cancelRoot := hb.SubscribeEvents("#")
	defer cancelRoot()
	sysCh, cancelSys := hb.SubscribeEvents("$SYS/#")
	defer cancelSys()
	busCh, cancelBus := hb.SubscribeEvents("bus/#")
	defer cancelBus()

	// Deterministic order: excluded $-prefixed event first, ordinary marker last.
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "$SYS/internal", Sender: "ext:test", PayloadJSON: `{"kind":"sys"}`,
	}); err != nil {
		t.Fatal(err)
	}
	res, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "bus/marker", Sender: "ext:test", PayloadJSON: `{"kind":"marker"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	topics := func(ch <-chan store.Event) []string {
		var out []string
		for {
			select {
			case ev := <-ch:
				out = append(out, ev.Topic)
			default:
				return out
			}
		}
	}

	if got := topics(rootCh); len(got) != 1 || got[0] != "bus/marker" {
		t.Fatalf("root subscriber matched topics %v, want [bus/marker]", got)
	}
	if got := topics(sysCh); len(got) != 1 || got[0] != "$SYS/internal" {
		t.Fatalf("explicit $SYS/# subscriber matched topics %v, want [$SYS/internal]", got)
	}
	if got := topics(busCh); len(got) != 1 || got[0] != "bus/marker" {
		t.Fatalf("bus/# subscriber matched topics %v, want [bus/marker]", got)
	}

	// Ensure the ordinary marker was the persisted event returned by ingress.
	if res.Event.Topic != "bus/marker" {
		t.Fatalf("marker ingress event = %+v", res.Event)
	}
}
