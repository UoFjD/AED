package hub_test

import (
	"context"
	"sync"
	"testing"

	"github.com/aed-runtime/aed/internal/hub"
)

// Finding #13 (Important): Concurrent SubscribeEvents/cancel/Close and Ingress must never panic with send-on-closed-channel.
func TestHubConcurrentNotifyAndUnsubscribeNoPanic(t *testing.T) {
	hb, _, _ := newTestHub(t, "")
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_, _ = hb.Ingress(ctx, hub.IngressRequest{
				Topic:       "bus/race/test",
				Sender:      "ext:ci",
				PayloadJSON: `{"i":1}`,
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_, cancel := hb.SubscribeEvents("bus/#")
			cancel()
		}
	}()
	wg.Wait()
}
