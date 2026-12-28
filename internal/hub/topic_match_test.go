package hub_test

import (
	"slices"
	"testing"

	"github.com/aed-runtime/aed/internal/hub"
)

func TestLiveAndHistoricalTopicFiltersAgree(t *testing.T) {
	hb, st, _ := newTestHub(t, "")
	topics := []string{"$SYS/state", "$private/value", "bus/marker"}
	for filter, want := range map[string][]string{
		"": topics, "#": topics[2:], "bus/#": topics[2:], "$SYS/#": topics[:1],
	} {
		t.Run(filter, func(t *testing.T) {
			ctx := t.Context()
			cursor, err := st.LatestSeq(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ch, cancel := hb.SubscribeEvents(filter)
			defer cancel()
			for _, topic := range topics {
				if _, err := hb.Ingress(ctx, hub.IngressRequest{Topic: topic, Sender: "ext:test", PayloadJSON: "{}"}); err != nil {
					t.Fatal(err)
				}
			}
			// Hub notifications are synchronous. Both paths must filter before delivery.
			var live, history []string
			for len(ch) > 0 {
				live = append(live, (<-ch).Topic)
			}
			rows, err := st.ListEventsSince(ctx, filter, cursor, len(want))
			if err != nil {
				t.Fatal(err)
			}
			for _, ev := range rows {
				history = append(history, ev.Topic)
			}
			if !slices.Equal(live, want) || !slices.Equal(history, want) {
				t.Fatalf("live=%v history=%v want=%v", live, history, want)
			}
		})
	}
}
