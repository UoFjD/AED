package mcp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

type TurnContextProvider interface {
	ActiveTurn(agentID string) (turnID int64, startSeq int64, ttl int, ok bool)
	TriggerReconcile()
}

type SpawnRequest struct {
	Name          string   `json:"name"`
	Mode          string   `json:"mode"` // "fork_self" or preset name
	Capabilities  []string `json:"capabilities"`
	MaxTurns      int      `json:"max_turns"`
	TTLSec        int      `json:"ttl_sec"`
	Worktree      string   `json:"worktree"` // "shared" | "isolated"
	InitialPrompt string   `json:"initial_prompt,omitempty"`
}

type SpawnResult struct {
	AgentID      string `json:"agent_id"`
	WorktreePath string `json:"worktree_path"`
	Branch       string `json:"branch,omitempty"`
	Forked       bool   `json:"forked,omitempty"`
}

type Spawner interface {
	Spawn(ctx context.Context, parentID string, req SpawnRequest) (*SpawnResult, error)
}

type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type Server struct {
	cfg     *config.Config
	store   *store.Store
	hub     *hub.Hub
	tc      TurnContextProvider
	spawner Spawner
}

func New(cfg *config.Config, st *store.Store, hb *hub.Hub, tc TurnContextProvider, spawner Spawner) *Server {
	return &Server{
		cfg:     cfg,
		store:   st,
		hub:     hb,
		tc:      tc,
		spawner: spawner,
	}
}

func (s *Server) SetSpawner(sp Spawner) { s.spawner = sp }

func (s *Server) ListTools(agentID string) []ToolDef {
	tools := baseToolDefs()
	ag, err := s.store.GetAgent(context.Background(), agentID)
	if err == nil {
		if allowed, _, _ := config.ParseSpawnCap(ag.Capabilities); allowed {
			tools = append(tools, spawnToolDef())
		}
	}
	return tools
}

func (s *Server) CallTool(ctx context.Context, agentID, name string, args json.RawMessage) (any, error) {
	ag, err := s.store.GetAgent(ctx, agentID)
	if err != nil {
		return nil, fmt.Errorf("[EPERM] unknown agent %q", agentID)
	}
	switch name {
	case "aed_emit":
		return s.toolEmit(ctx, ag, args)
	case "aed_watch":
		return s.toolWatch(ctx, ag, args)
	case "aed_await":
		return s.toolAwait(ctx, ag, args)
	case "aed_inspect":
		return s.toolInspect(ctx, ag, args)
	case "aed_slot":
		return s.toolSlot(ctx, ag, args)
	case "aed_obligation":
		return s.toolObligation(ctx, ag, args)
	case "aed_lease":
		return s.toolLease(ctx, ag, args)
	case "aed_spawn":
		return s.toolSpawn(ctx, ag, args)
	default:
		return nil, fmt.Errorf("[EINVAL] unknown tool %q", name)
	}
}

func baseToolDefs() []ToolDef {
	return []ToolDef{
		{
			Name:        "aed_emit",
			Description: "Emit a structured event to an allowed MQTT topic (max 32KiB), optionally fenced by a lease epoch.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"topic", "payload"},
				"properties": map[string]any{
					"topic":          map[string]any{"type": "string"},
					"payload":        map[string]any{},
					"fence_resource": map[string]any{"type": "string"},
					"fence_epoch":    map[string]any{"type": "integer"},
					"reply_to":       map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "aed_watch",
			Description: "Watch future events and toggle mask_non_irq. Enabling wake keeps unread messages but wakes only on new events. Use aed_await for same-turn replies.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"subscribe": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type":     "object",
							"required": []string{"filter", "wake"},
							"properties": map[string]any{
								"filter": map[string]any{"type": "string"},
								"wake":   map[string]any{"type": "boolean"},
							},
						},
					},
					"unsubscribe":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"mask_non_irq": map[string]any{"type": "boolean"},
				},
			},
		},
		{
			Name:        "aed_await",
			Description: "Arm a level-triggered wakeup predicate (any_topics, all_topics, obligations, timeout_sec), optionally emitting an event atomically before arming at emitted_seq, and return immediately so you can finish your turn cleanly.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"timeout_sec"},
				"properties": map[string]any{
					"any_topics":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"all_topics":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"obligations": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"since_seq":   map[string]any{"type": "integer"},
					"timeout_sec": map[string]any{"type": "integer"},
					"emit": map[string]any{
						"type":        "object",
						"description": "Optional event to emit atomically before arming the wait at emitted_seq",
						"properties": map[string]any{
							"topic":          map[string]any{"type": "string"},
							"payload":        map[string]any{},
							"fence_resource": map[string]any{"type": "string"},
							"fence_epoch":    map[string]any{"type": "integer"},
							"reply_to":       map[string]any{"type": "string"},
						},
						"required": []string{"topic", "payload"},
					},
				},
			},
		},
		{
			Name:        "aed_inspect",
			Description: "Read-only URI inspection: aed://proc, aed://inbox, aed://slot[/key], aed://obligation[/id], aed://bus/<filter>, aed://transcript/<agent>[/turn/<id>], aed://files/<path>.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"uri"},
				"properties": map[string]any{
					"uri":       map[string]any{"type": "string"},
					"query":     map[string]any{"type": "string"},
					"since_seq": map[string]any{"type": "integer"},
					"limit":     map[string]any{"type": "integer"},
					"ack":       map[string]any{"type": "boolean"},
				},
			},
		},
		{
			Name:        "aed_slot",
			Description: "Atomically update a versioned shared state slot using CAS expected_version (0 to create).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"key", "expected_version", "value", "summary"},
				"properties": map[string]any{
					"key":              map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"value":            map[string]any{"type": "object"},
					"summary":          map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "aed_obligation",
			Description: "Manage closed-loop work obligations: open, claim, resolve (enforces clean git if required), block, cancel.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"action"},
				"properties": map[string]any{
					"action":            map[string]any{"type": "string", "enum": []string{"open", "claim", "resolve", "block", "cancel"}},
					"id":                map[string]any{"type": "string"},
					"parent_id":         map[string]any{"type": "string"},
					"assignee":          map[string]any{"type": "string"},
					"title":             map[string]any{"type": "string"},
					"spec":              map[string]any{"type": "object", "description": "Structured JSON specification object (for action='open')"},
					"require_clean_git": map[string]any{"type": "boolean", "description": "Only used with action='open'; enforces clean git and auto-captures resolved_git on resolve"},
					"result":            map[string]any{"type": "object", "description": "Structured JSON object (e.g. {\"summary\":\"...\"}); required for resolve/block"},
				},
			},
		},
		{
			Name:        "aed_lease",
			Description: "Acquire, release, or transfer fenced resource leases (turn-scoped, TTL-scoped, or role/master transfer).",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"action", "resource"},
				"properties": map[string]any{
					"action":       map[string]any{"type": "string", "enum": []string{"acquire", "release", "transfer"}},
					"resource":     map[string]any{"type": "string"},
					"scope":        map[string]any{},
					"target_agent": map[string]any{"type": "string"},
				},
			},
		},
	}
}

func spawnToolDef() ToolDef {
	return ToolDef{
		Name:        "aed_spawn",
		Description: "Spawn a bounded child ACP agent from an allowlisted preset or fork_self with attenuated capabilities and turn quota.",
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"name", "mode", "capabilities", "max_turns", "worktree"},
			"properties": map[string]any{
				"name":           map[string]any{"type": "string"},
				"mode":           map[string]any{"type": "string"},
				"capabilities":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"max_turns":      map[string]any{"type": "integer"},
				"ttl_sec":        map[string]any{"type": "integer"},
				"worktree":       map[string]any{"type": "string", "enum": []string{"shared", "isolated"}},
				"initial_prompt": map[string]any{"type": "string"},
			},
		},
	}
}
