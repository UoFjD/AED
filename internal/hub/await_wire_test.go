package hub_test

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

func TestRejectedAwaitNeverReachesMQTT(t *testing.T) {
	ctx := t.Context()
	hb, st, paths := newTestHub(t, "")
	if err := st.UpsertAgent(ctx, store.Agent{ID: "arch", Preset: "mock", State: "idle", Capabilities: []string{"emit:bus/#", "sub:bus/#"}}); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TRIGGER abort_wait BEFORE INSERT ON waits BEGIN SELECT RAISE(ABORT,'wait rejected'); END"); err != nil {
		t.Fatal(err)
	}
	c, _ := dialMQTT(t, "unix", paths.MQTTSock, "observer", "observer", "")
	defer c.close()
	c.subscribe(t, "bus/#")
	srv := mcp.New(&config.Config{}, st, hb, nil, nil)
	_, err = srv.CallTool(ctx, "arch", "aed_await", json.RawMessage(`{"any_topics":["bus/result"],"timeout_sec":30,"emit":{"topic":"bus/job","payload":{"job":1}}}`))
	if err == nil || !strings.Contains(err.Error(), "wait rejected") {
		t.Fatalf("expected injected failure, got %v", err)
	}
	// The next publish on this connection must be the sentinel, never the failed job.
	if _, err = hb.Ingress(ctx, hub.IngressRequest{Topic: "bus/sentinel", Sender: "human:cli", PayloadJSON: "{}"}); err != nil {
		t.Fatal(err)
	}
	if got := c.readPacket(t).TopicName; got != "bus/sentinel" {
		t.Fatalf("unexpected broadcast: %s", got)
	}
}
