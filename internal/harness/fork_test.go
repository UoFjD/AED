package harness_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

func TestNestedForkRefund(t *testing.T) {
	mock, bridge := buildMockBinaries(t)
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	p, _ := config.ResolvePaths(ws)
	ctx := t.Context()
	must := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	s, e := store.Open(p.StateDB)
	must(e)
	defer s.Close()
	cfg := &config.Config{
		Instance: config.InstanceConfig{WorkspaceAbs: ws, InitialMaster: "root", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true},
		Presets:  map[string]config.PresetConfig{"p": {Command: mock, Args: []string{"-acp-mcp", "-scenario=echo"}, MCPTransport: "auto"}},
		Agents: map[string]config.AgentConfig{"root": {
			ID: "root", Preset: "p", Host: "local", Worktree: "shared", PermissionMode: "deny", MaxTurns: 20,
			Capabilities: []string{"spawn:max_children=3", "emit:bus/#"},
		}},
	}
	h, e := hub.New(cfg, s, p)
	must(e)
	must(h.Start(ctx))
	defer h.Close()
	srv := mcp.New(cfg, s, h, nil, nil)
	pool := harness.NewPool(cfg, s, h, p, srv, bridge)
	defer pool.StopAll(ctx)
	srv.SetSpawner(pool)
	must(pool.StartAgent(ctx, "root"))
	spawn := func(parent, name string, cap []string, max int) error {
		b, _ := json.Marshal(mcp.SpawnRequest{Name: name, Mode: "fork_self", Capabilities: cap, MaxTurns: max, Worktree: "isolated", TTLSec: 60})
		v, e := srv.CallTool(ctx, parent, "aed_spawn", b)
		t.Log(parent, name, v, e)
		return e
	}
	must(spawn("root", "kid", []string{"spawn:fork_only,max_children=1", "emit:bus/a"}, 6))
	if spawn("kid", "bad", []string{"emit:bus/#"}, 1) == nil {
		t.Fatal("escalation")
	}
	must(spawn("kid", "leaf", []string{"emit:bus/a"}, 2))
	get := func(id string) *store.Agent { a, e := s.GetAgent(ctx, id); must(e); return a }
	if get("root").MaxTurns != 14 || get("kid").MaxTurns != 4 {
		t.Fatal("debit")
	}
	leaf := get("leaf")
	path := filepath.Join(leaf.WorktreePath, "draft")
	must(os.WriteFile(path, []byte("uncommitted"), 0600))
	tr, e := s.StartTurn(ctx, "leaf", nil, 8, nil)
	must(e)
	_, e = s.EndTurn(ctx, tr.ID, nil, 0, 0, 0, "end_turn")
	must(e)
	leaf = get("leaf")
	for i := 0; i < 2; i++ {
		retired, err := s.ExpireChild(ctx, "leaf", *leaf.ExpiresAt)
		must(err)
		if retired != (i == 0) {
			t.Fatal("retirement", i)
		}
		if retired {
			pool.HandleAgentExpired(ctx, *leaf)
		}
	}
	v, e := os.ReadFile(path)
	must(e)
	if string(v) != "uncommitted" || get("kid").MaxTurns != 5 {
		t.Fatal("refund/draft")
	}
	t.Log("remaining after 1 spent and double callback", get("kid").MaxTurns)
}
