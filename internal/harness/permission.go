package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/rs/xid"

	"github.com/aed-runtime/aed/internal/hub"
)

type PermissionOption struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
}

type ToolCallLocation struct {
	Path string `json:"path"`
	Line int    `json:"line,omitempty"`
}

type ToolCallInfo struct {
	ToolCallID string             `json:"toolCallId"`
	Title      string             `json:"title"`
	Kind       string             `json:"kind"`
	Locations  []ToolCallLocation `json:"locations"`
	RawInput   map[string]any     `json:"rawInput"`
}

type PermissionParams struct {
	SessionID string             `json:"sessionId"`
	ToolCall  ToolCallInfo       `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

type PermissionRequest struct {
	ReqID    string             `json:"req_id"`
	AgentID  string             `json:"agent_id"`
	ToolCall ToolCallInfo       `json:"tool_call"`
	Options  []PermissionOption `json:"options"`
}

type PermissionDecision struct {
	Allow  bool   `json:"allow"`
	Reason string `json:"reason,omitempty"`
}

func isPathWithin(worktreePath, targetPath string) bool {
	if worktreePath == "" || targetPath == "" {
		return false
	}
	wtAbs, err := filepath.Abs(worktreePath)
	if err != nil {
		return false
	}
	if realWT, err := filepath.EvalSymlinks(wtAbs); err == nil {
		wtAbs = realWT
	}
	wtAbs = filepath.Clean(wtAbs)

	cand := targetPath
	if !filepath.IsAbs(cand) {
		cand = filepath.Join(wtAbs, cand)
	}
	cand = filepath.Clean(cand)

	// Resolve symlinks on the deepest existing ancestor (including dangling symlinks) to defeat symlink escapes.
	resolved, ok := resolveDeepest(cand, 0)
	if !ok {
		return false
	}
	if resolved == wtAbs {
		return true
	}
	return strings.HasPrefix(resolved, wtAbs+string(filepath.Separator))
}

func resolveDeepest(p string, depth int) (string, bool) {
	if depth > 16 {
		return "", false
	}
	cur := filepath.Clean(p)
	var tail []string
	for {
		info, err := os.Lstat(cur)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				target, rerr := os.Readlink(cur)
				if rerr != nil {
					return "", false
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(filepath.Dir(cur), target)
				}
				parts := append([]string{target}, tail...)
				return resolveDeepest(filepath.Join(parts...), depth+1)
			}
			realPath, rerr := filepath.EvalSymlinks(cur)
			if rerr != nil {
				return "", false
			}
			parts := append([]string{realPath}, tail...)
			return filepath.Clean(filepath.Join(parts...)), true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
	return filepath.Clean(p), true
}

func EvaluateAutoWorktree(worktreePath string, params PermissionParams) bool {
	kind := strings.ToLower(params.ToolCall.Kind)
	switch kind {
	case "read", "search", "fetch", "think":
		return true
	case "execute":
		knownDir := false
		if params.ToolCall.RawInput != nil {
			for _, k := range []string{"cwd", "workdir", "directory"} {
				if v, ok := params.ToolCall.RawInput[k].(string); ok && v != "" {
					knownDir = true
					if !isPathWithin(worktreePath, v) {
						return false
					}
				}
			}
		}
		return knownDir
	default:
		var paths []string
		for _, loc := range params.ToolCall.Locations {
			if loc.Path != "" {
				paths = append(paths, loc.Path)
			}
		}
		if params.ToolCall.RawInput != nil {
			for _, k := range []string{"path", "file_path", "target_file", "filename"} {
				if v, ok := params.ToolCall.RawInput[k].(string); ok && v != "" {
					paths = append(paths, v)
				}
			}
		}
		if len(paths) == 0 {
			return false
		}
		for _, p := range paths {
			if !isPathWithin(worktreePath, p) {
				return false
			}
		}
		return true
	}
}

// AED authorizes a single request. Never select a persistent grant or
// fabricate an option the adapter did not offer.
func PickOption(options []PermissionOption, allow bool) PermissionOption {
	kind := "reject_once"
	if allow {
		kind = "allow_once"
	}
	for _, opt := range options {
		if opt.OptionID != "" && strings.EqualFold(opt.Kind, kind) {
			return opt
		}
	}
	return PermissionOption{}
}

func PickOptionID(options []PermissionOption, allow bool) string {
	return PickOption(options, allow).OptionID
}

type PermissionBroker struct {
	hub *hub.Hub

	mu        sync.Mutex
	pending   map[string]chan PermissionDecision
	requests  map[string]PermissionRequest
	forwarder func(PermissionRequest)
}

func NewPermissionBroker(hb *hub.Hub) *PermissionBroker {
	pb := &PermissionBroker{
		hub:      hb,
		pending:  make(map[string]chan PermissionDecision),
		requests: make(map[string]PermissionRequest),
	}
	// Only the authenticated local control plane can originate human decisions.
	hb.OnIngressEvent(func(ev hubEvent) {
		if !strings.HasPrefix(ev.Topic, "human/reply/") {
			return
		}
		if !strings.HasPrefix(ev.Sender, "human:") {
			return
		}
		reqID := strings.TrimPrefix(ev.Topic, "human/reply/")
		var dec struct {
			Allow  *bool  `json:"allow"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(ev.PayloadJSON), &dec); err != nil || dec.Allow == nil {
			return
		}
		_ = pb.Resolve(reqID, *dec.Allow, dec.Reason)
	})
	return pb
}

func (pb *PermissionBroker) SetForwarder(fn func(PermissionRequest)) {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	pb.forwarder = fn
}

func (pb *PermissionBroker) ListPending() []PermissionRequest {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	out := make([]PermissionRequest, 0, len(pb.requests))
	for _, r := range pb.requests {
		out = append(out, r)
	}
	return out
}

func (pb *PermissionBroker) Resolve(reqID string, allow bool, reason string) error {
	pb.mu.Lock()
	ch, ok := pb.pending[reqID]
	if ok {
		delete(pb.pending, reqID)
		delete(pb.requests, reqID)
	}
	pb.mu.Unlock()
	if !ok {
		return fmt.Errorf("permission request %q not found or already resolved", reqID)
	}
	select {
	case ch <- PermissionDecision{Allow: allow, Reason: reason}:
	default:
	}
	_ = pb.hub.ClearRetained("human/permission/" + reqID)
	return nil
}

func (pb *PermissionBroker) Request(ctx context.Context, agentID string, params PermissionParams) (PermissionDecision, error) {
	reqID := "perm_" + xid.New().String()
	req := PermissionRequest{
		ReqID:    reqID,
		AgentID:  agentID,
		ToolCall: params.ToolCall,
		Options:  params.Options,
	}
	ch := make(chan PermissionDecision, 1)

	pb.mu.Lock()
	pb.pending[reqID] = ch
	pb.requests[reqID] = req
	fwd := pb.forwarder
	pb.mu.Unlock()

	payload, _ := json.Marshal(req)
	ttl0 := 0
	_, _ = pb.hub.Ingress(ctx, hub.IngressRequest{
		Topic:        "human/permission/" + reqID,
		Sender:       "agent:" + agentID,
		GroundingTTL: &ttl0,
		PayloadJSON:  string(payload),
		Retain:       true,
	})
	if fwd != nil {
		go fwd(req)
	}

	select {
	case dec := <-ch:
		return dec, nil
	case <-ctx.Done():
		pb.mu.Lock()
		delete(pb.pending, reqID)
		delete(pb.requests, reqID)
		pb.mu.Unlock()
		_ = pb.hub.ClearRetained("human/permission/" + reqID)
		return PermissionDecision{Allow: false, Reason: "cancelled"}, ctx.Err()
	}
}
