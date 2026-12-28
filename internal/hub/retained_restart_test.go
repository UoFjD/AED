package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"reflect"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

func decodeJSON(t *testing.T, b []byte) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("decode json %q: %v", string(b), err)
	}
	return v
}

func assertJSONEqual(t *testing.T, got []byte, want any) {
	t.Helper()
	wantBytes, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if gv, wv := decodeJSON(t, got), decodeJSON(t, wantBytes); !reflect.DeepEqual(gv, wv) {
		t.Fatalf("retained payload = %s, want %s", string(got), string(wantBytes))
	}
}

func TestHubRestartRepublishesRetainedSnapshotsWithoutDuplicateEvents(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:            "restart-test",
			WorkspaceAbs:    ws,
			InitialMaster:   "arch",
			MaxGroundingTTL: 8,
		},
		MQTT: config.MQTTConfig{
			UnixSocket:          true,
			GroundingPrincipals: []string{"ext:*"},
		},
	}
	openStore := func() *store.Store {
		st, err := store.Open(paths.StateDB)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	st := openStore()
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "mock", Host: "local", WorktreeMode: "shared",
		WorktreePath: ws, State: "idle", ContextTokensEst: 42,
	}); err != nil {
		t.Fatal(err)
	}
	turn, err := st.StartTurn(ctx, "arch", []int64{0}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.EndTurn(ctx, turn.ID, nil, 42, 0, 0, "end_turn"); err != nil {
		t.Fatal(err)
	}
	_, _, updated, err := st.UpsertSlotCASWithEvent(ctx, "build/state", 0, `{"phase":"ok"}`, "initial state", "agent:arch", &turn.ID, store.Event{
		Topic: "bus/slot/build/state/updated", Sender: "agent:arch", CausationTurnID: &turn.ID,
	})
	if err != nil {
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
	persisted, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "bus/persisted",
		Sender:      "human:test",
		PayloadJSON: `{"keep":true}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st = openStore()
	t.Cleanup(func() { _ = st.Close() })
	hb, err = hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hb.Close() })

	evs, err := st.ListEventsSince(ctx, "#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(evs, []store.Event{*updated, persisted.Event}) ||
		evs[1].Topic != "bus/persisted" || evs[1].PayloadJSON != `{"keep":true}` {
		t.Fatalf("events after restart = %+v, want original slot update and persisted event in order", evs)
	}

	cl, ack := dialMQTT(t, "unix", paths.MQTTSock, "retained-observer", "observer", "")
	defer cl.close()
	if ack.ReasonCode != 0 {
		t.Fatalf("connect rejected: %d", ack.ReasonCode)
	}
	cl.subscribe(t, "sys/#")
	got := make(map[string][]byte)
	for i := 0; i < 3; i++ {
		pk := cl.readPacket(t)
		if !pk.FixedHeader.Retain {
			t.Fatalf("snapshot on %s was not retained", pk.TopicName)
		}
		got[pk.TopicName] = pk.Payload
	}
	if len(got) != 3 {
		t.Fatalf("retained topics = %v, want 3 distinct snapshots", got)
	}

	sl, err := st.GetSlot(ctx, "build/state")
	if err != nil {
		t.Fatal(err)
	}
	slotBytes, err := json.Marshal(sl)
	if err != nil {
		t.Fatal(err)
	}
	if payload, ok := got["sys/slot/build/state"]; !ok {
		t.Fatalf("missing retained slot snapshot; got topics %v", got)
	} else if !reflect.DeepEqual(decodeJSON(t, payload), decodeJSON(t, slotBytes)) {
		t.Fatalf("slot snapshot = %s, want %s", payload, slotBytes)
	}

	if payload, ok := got["sys/instance/master"]; !ok {
		t.Fatalf("missing retained master snapshot; got topics %v", got)
	} else {
		assertJSONEqual(t, payload, map[string]any{"holder": "arch", "epoch": int64(1)})
	}

	if payload, ok := got["sys/agent/arch/state"]; !ok {
		t.Fatalf("missing retained agent state snapshot; got topics %v", got)
	} else {
		assertJSONEqual(t, payload, map[string]any{
			"agent":              "arch",
			"state":              "idle",
			"turn_id":            turn.ID,
			"context_tokens_est": 42,
		})
	}
}

func TestIngressBroadcastFailureIsLoggedWithoutPayload(t *testing.T) {
	hb, st, _ := newTestHub(t, "")
	ctx := context.Background()

	var logs bytes.Buffer
	orig := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(orig) })

	const payloadMarker = "raw_payload_must_not_be_logged"
	res, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "bus/bad/#",
		Sender:      "human:test",
		PayloadJSON: fmt.Sprintf(`{"marker":%q}`, payloadMarker),
	})
	if err != nil {
		t.Fatalf("durable ingress failed because broadcast failed: %v", err)
	}
	if res.Event.Seq <= 0 {
		t.Fatalf("missing durable seq: %+v", res.Event)
	}
	evs, err := st.ListEventsSince(ctx, "#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != res.Event.Seq || evs[0].Topic != "bus/bad/#" {
		t.Fatalf("durable event not preserved: %+v", evs)
	}

	out := logs.String()
	for _, want := range []string{
		fmt.Sprintf("seq=%d", res.Event.Seq),
		`topic="bus/bad/#"`,
		"protocol violation: topic contains wildcards",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("broadcast failure log missing %q: %s", want, out)
		}
	}
	if strings.Contains(out, payloadMarker) {
		t.Fatalf("broadcast failure log leaked raw payload: %s", out)
	}
}
