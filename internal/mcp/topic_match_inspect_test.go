package mcp_test

import (
	"context"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestInspectBusTopicMatchExcludesDollarRootWildcard(t *testing.T) {
	srv, st, _, _, _, ws := setupMCP(t)
	ctx := context.Background()

	// Deterministic order: excluded $-prefixed event first, ordinary marker last.
	if _, err := st.InsertEvent(ctx, store.Event{Topic: "$SYS/state", Sender: "agent:test", PayloadJSON: `{"kind":"sys"}`}); err != nil {
		t.Fatal(err)
	}
	marker, err := st.InsertEvent(ctx, store.Event{Topic: "bus/marker", Sender: "agent:test", PayloadJSON: `{"kind":"marker"}`})
	if err != nil {
		t.Fatal(err)
	}

	res, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": "aed://bus"})
	if err != nil {
		t.Fatal(err)
	}
	evs := res.(map[string]any)["events"].([]store.Event)
	if len(evs) != 1 || evs[0].Seq != marker.Seq || evs[0].Topic != "bus/marker" {
		t.Fatalf("aed://bus events = %+v, want only marker %+v", evs, marker)
	}

	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "sysreader", Preset: "codex", Host: "local", WorktreeMode: "shared",
		WorktreePath: ws, State: "running",
		Capabilities: []string{"inspect:bus", "sub:$SYS/#"}, MaxTurns: 10,
	}); err != nil {
		t.Fatal(err)
	}
	sysRes, err := callJSON(t, srv, "sysreader", "aed_inspect", map[string]any{"uri": "aed://bus/$SYS/#"})
	if err != nil {
		t.Fatal(err)
	}
	sysEvs := sysRes.(map[string]any)["events"].([]store.Event)
	if len(sysEvs) != 1 || sysEvs[0].Topic != "$SYS/state" {
		t.Fatalf("aed://bus/$SYS/# events = %+v, want only $SYS/state", sysEvs)
	}
}
