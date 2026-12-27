package harness

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/gitutil"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type agentProc struct {
	agentID      string
	client       *acpClient
	caps         acpCapabilities
	sessionID    string
	worktreePath string
	remoteSock   string
	permMode     string
	crashes      int
	stopping     atomic.Bool
}

type Pool struct {
	cfg        *config.Config
	store      *store.Store
	hub        *hub.Hub
	paths      config.Paths
	mcpSrv     *mcp.Server
	aedBinPath string
	permBroker *PermissionBroker

	mu              sync.RWMutex
	stopped         bool
	wtMu            sync.Mutex
	watchWG         sync.WaitGroup
	procs           map[string]*agentProc
	diagnostics     map[string]*adapterDiagnostics
	tokens          map[string]string
	expiredDone     map[string]bool
	recoveryBackoff time.Duration
	onRecovery      func(agentID string, prevTurn int64)
	onReconcile     func()
	sshLauncher     func(ac config.AgentConfig, localRunSock string, preset config.PresetConfig) (cmd string, args []string, remoteSock string)
}

func NewPool(cfg *config.Config, st *store.Store, hb *hub.Hub, paths config.Paths, mcpSrv *mcp.Server, aedBinPath string) *Pool {
	return &Pool{
		cfg:             cfg,
		store:           st,
		hub:             hb,
		paths:           paths,
		mcpSrv:          mcpSrv,
		aedBinPath:      aedBinPath,
		permBroker:      NewPermissionBroker(hb),
		procs:           make(map[string]*agentProc),
		diagnostics:     make(map[string]*adapterDiagnostics),
		tokens:          make(map[string]string),
		expiredDone:     make(map[string]bool),
		recoveryBackoff: 1 * time.Second,
	}
}

func (p *Pool) SetMCPServer(srv *mcp.Server)                      { p.mu.Lock(); p.mcpSrv = srv; p.mu.Unlock() }
func (p *Pool) SetRecoveryBackoff(d time.Duration)                { p.mu.Lock(); p.recoveryBackoff = d; p.mu.Unlock() }
func (p *Pool) SetOnRecovery(fn func(string, int64))              { p.mu.Lock(); p.onRecovery = fn; p.mu.Unlock() }
func (p *Pool) SetOnReconcile(fn func())                          { p.mu.Lock(); p.onReconcile = fn; p.mu.Unlock() }
func (p *Pool) SetPermissionForwarder(fn func(PermissionRequest)) { p.permBroker.SetForwarder(fn) }
func (p *Pool) PermissionBroker() *PermissionBroker               { return p.permBroker }

func (p *Pool) ApprovePermission(ctx context.Context, reqID string, allow bool, reason string) error {
	return p.permBroker.Resolve(reqID, allow, reason)
}

func (p *Pool) AgentToken(agentID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tok, ok := p.tokens[agentID]; ok {
		return tok
	}
	buf := make([]byte, 20)
	_, _ = rand.Read(buf)
	tok := hex.EncodeToString(buf)
	p.tokens[agentID] = tok
	return tok
}

func (p *Pool) ValidateAgentToken(agentID, tok string) bool {
	p.mu.RLock()
	expected, ok := p.tokens[agentID]
	p.mu.RUnlock()
	if !ok || expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(tok)) == 1
}

func (p *Pool) StartAgent(ctx context.Context, agentID string) error {
	ac, ok := p.cfg.Agents[agentID]
	if !ok {
		return fmt.Errorf("agent %q not found in config", agentID)
	}
	preset, ok := p.cfg.Presets[ac.Preset]
	if !ok {
		return fmt.Errorf("preset %q not found", ac.Preset)
	}

	wtPath := p.cfg.Instance.WorkspaceAbs
	branch := ""
	if ac.Host != "" && ac.Host != "local" {
		wtPath = ac.RemoteWorkspace
	} else if ac.Worktree == "isolated" {
		var err error
		p.wtMu.Lock()
		wtPath, branch, err = gitutil.CreateWorktree(ctx, p.cfg.Instance.WorkspaceAbs, agentID)
		p.wtMu.Unlock()
		if err != nil {
			return err
		}
	}

	// P0-2: Preserve persisted acp_session_id and turns_used across full AED instance restarts.
	existingSessionID := ""
	existingTurnsUsed := 0
	if prev, err := p.store.GetAgent(ctx, agentID); err == nil {
		existingSessionID = prev.ACPSessionID
		existingTurnsUsed = prev.TurnsUsed
	}

	if err := p.store.UpsertAgent(ctx, store.Agent{
		ID:           agentID,
		Preset:       ac.Preset,
		Host:         ac.Host,
		WorktreeMode: ac.Worktree,
		WorktreePath: wtPath,
		GitBranch:    branch,
		State:        "idle",
		Capabilities: ac.Capabilities,
		MaxTurns:     ac.MaxTurns,
	}); err != nil {
		return err
	}
	if err := p.store.ApplyWatch(ctx, agentID, ac.Subscriptions, nil, nil); err != nil {
		return err
	}

	_, err := p.bootProcess(ctx, agentID, ac, preset, wtPath, existingSessionID, "", 0, existingTurnsUsed > 0)
	return err
}

func (p *Pool) bootProcess(
	ctx context.Context,
	agentID string,
	ac config.AgentConfig,
	preset config.PresetConfig,
	wtPath string,
	resumeSessionID string,
	forkFromSessionID string,
	priorCrashes int,
	hadPriorTurns bool,
) (bool, error) {
	p.mu.RLock()
	if p.stopped {
		p.mu.RUnlock()
		return false, fmt.Errorf("pool stopped")
	}
	p.mu.RUnlock()
	cmdName := preset.Command
	cmdArgs := append([]string(nil), preset.Args...)
	cmdDir := wtPath
	remoteSock := ""

	if ac.Host != "" && ac.Host != "local" {
		p.mu.RLock()
		launcher := p.sshLauncher
		p.mu.RUnlock()
		// P0-4: Forward ONLY the restricted worker mcp.sock (NEVER the control-plane run.sock).
		if launcher != nil {
			cmdName, cmdArgs, remoteSock = launcher(ac, p.paths.MCPSock, preset)
		} else {
			cmdName, cmdArgs, remoteSock = BuildSSHCommand(ac, p.paths.MCPSock, preset)
		}
		cmdDir = ""
	}

	tok := p.AgentToken(agentID)
	permMode := ac.PermissionMode
	if permMode == "" {
		permMode = "delegate"
	}

	reqHandler := func(rctx context.Context, method string, params json.RawMessage) (any, *rpcErrObj) {
		switch method {
		case "mcp/message", "mcp/request":
			// P0-1: Support official MCP-over-ACP RFD flat envelope:
			// {"serverId":"aed:<id>","requestId":"...","method":"server/discover","params":{...}}
			// returning carrier {"result":...} or {"error":...}, plus legacy {"message":{...}} fallback.
			var env struct {
				ServerID  string          `json:"serverId"`
				RequestID string          `json:"requestId"`
				Method    string          `json:"method"`
				Params    json.RawMessage `json:"params"`
				Message   json.RawMessage `json:"message"`
			}
			if err := json.Unmarshal(params, &env); err != nil {
				return nil, &rpcErrObj{Code: -32602, Message: err.Error()}
			}
			if env.ServerID != "" && env.ServerID != "aed:"+agentID {
				return nil, &rpcErrObj{Code: -32002, Message: fmt.Sprintf("unknown mcp serverId %q", env.ServerID)}
			}
			p.mu.RLock()
			srv := p.mcpSrv
			p.mu.RUnlock()
			if srv == nil {
				return nil, &rpcErrObj{Code: -32000, Message: "mcp server unavailable"}
			}
			if env.Method != "" {
				return srv.HandleACPMCPMethod(rctx, agentID, env.Method, env.Params), nil
			}
			if len(env.Message) > 0 {
				respBytes, err := srv.HandleJSONRPC(rctx, agentID, env.Message)
				if err != nil {
					return nil, &rpcErrObj{Code: -32000, Message: err.Error()}
				}
				var decoded any
				_ = json.Unmarshal(respBytes, &decoded)
				return decoded, nil
			}
			return nil, &rpcErrObj{Code: -32602, Message: "mcp/message missing method"}

		case "session/request_permission":
			var pp PermissionParams
			if err := json.Unmarshal(params, &pp); err != nil {
				return nil, &rpcErrObj{Code: -32602, Message: err.Error()}
			}
			allow := false
			switch permMode {
			case "deny":
				allow = false
			case "auto_worktree":
				allow = EvaluateAutoWorktree(wtPath, pp)
			case "delegate":
				dec, err := p.permBroker.Request(rctx, agentID, pp)
				allow = err == nil && dec.Allow
			}
			optID := PickOptionID(pp.Options, allow)
			return map[string]any{
				"outcome": map[string]any{
					"outcome":  "selected",
					"optionId": optID,
				},
			}, nil
		}
		return nil, &rpcErrObj{Code: -32601, Message: "unsupported client method: " + method}
	}

	diag := &adapterDiagnostics{model: ac.Model}
	if ac.Model != "" {
		diag.selection = "unconfirmed"
	}
	p.mu.Lock()
	p.diagnostics[agentID] = diag
	p.mu.Unlock()
	cl, err := startACPClient(ctx, agentID, cmdDir, cmdName, cmdArgs, diag, reqHandler)
	if err != nil {
		return false, err
	}

	initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	caps, err := cl.initialize(initCtx)
	if err != nil {
		cl.close()
		return false, fmt.Errorf("acp initialize %s: %w", agentID, err)
	}

	// Build dual MCP injection config (P0-1: default "stdio" baseline; "auto"/"acp" use RFD MCP-over-ACP)
	useACPMCP := preset.MCPTransport == "acp" || (preset.MCPTransport == "auto" && caps.MCPACP)
	var mcpServers []map[string]any
	if useACPMCP {
		mcpServers = []map[string]any{
			{"type": "acp", "name": "aed", "serverId": "aed:" + agentID},
		}
	} else {
		aedBin := p.aedBinPath
		sockForMCP := p.paths.MCPSock
		if ac.Host != "" && ac.Host != "local" {
			aedBin = ac.RemoteAEDBin
			if aedBin == "" {
				aedBin = "aed"
			}
			sockForMCP = remoteSock
		}
		mcpServers = []map[string]any{
			{
				"name":    "aed",
				"command": aedBin,
				"args":    []string{"mcp-stdio", "--sock", sockForMCP, "--agent", agentID},
				"env":     []map[string]string{{"name": "AED_MCP_TOKEN", "value": tok}},
			},
		}
	}

	sessID := ""
	rebuilt := false
	forkedOK := false

	// Attempt session/fork if requested
	if forkFromSessionID != "" && caps.ForkSession {
		if res, err := cl.call(initCtx, "session/fork", map[string]any{
			"sessionId":  forkFromSessionID,
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		}); err == nil {
			var s struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(res, &s)
			if s.SessionID != "" {
				sessID = s.SessionID
				forkedOK = true
			}
		}
	}

	// Attempt session/load or session/resume when recovering
	if sessID == "" && resumeSessionID != "" {
		if res, err := cl.call(initCtx, "session/load", map[string]any{
			"sessionId":  resumeSessionID,
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		}); err == nil {
			var s struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(res, &s)
			if s.SessionID != "" {
				sessID = s.SessionID
			} else {
				sessID = resumeSessionID
			}
		} else if res, err := cl.call(initCtx, "session/resume", map[string]any{
			"sessionId":  resumeSessionID,
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		}); err == nil {
			var s struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(res, &s)
			if s.SessionID != "" {
				sessID = s.SessionID
			} else {
				sessID = resumeSessionID
			}
		} else {
			rebuilt = true
		}
	}

	if sessID == "" {
		res, err := cl.call(initCtx, "session/new", map[string]any{
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		})
		if err != nil {
			cl.close()
			return false, fmt.Errorf("acp session/new %s: %w", agentID, err)
		}
		var s struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(res, &s)
		sessID = s.SessionID
		if hadPriorTurns {
			rebuilt = true
		}
	}

	// Optional explicit model selection via ACP session/set_model or session/set_config_option (best-effort)
	if ac.Model != "" && sessID != "" {
		if _, err = cl.call(initCtx, "session/set_model", map[string]any{
			"sessionId": sessID,
			"modelId":   ac.Model,
		}); err != nil {
			_, err = cl.call(initCtx, "session/set_config_option", map[string]any{
				"sessionId": sessID,
				"configId":  "model",
				"value":     ac.Model,
			})
		}
		if err == nil {
			diag.mu.Lock()
			diag.selection = "accepted"
			diag.mu.Unlock()
		}
	}
	proc := &agentProc{
		agentID:      agentID,
		client:       cl,
		caps:         caps,
		sessionID:    sessID,
		worktreePath: wtPath,
		remoteSock:   remoteSock,
		permMode:     permMode,
		crashes:      priorCrashes,
	}

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		cl.close()
		return false, fmt.Errorf("pool stopped")
	}
	if old, exists := p.procs[agentID]; exists {
		old.stopping.Store(true)
	}
	p.procs[agentID] = proc
	onRec := p.onRecovery
	p.watchWG.Add(1)
	p.mu.Unlock()

	_ = p.store.UpdateAgentSession(ctx, agentID, sessID)
	_ = p.store.UpdateAgentState(ctx, agentID, "idle")
	statePayload, _ := json.Marshal(map[string]any{"agent": agentID, "state": "idle", "session_id": sessID})
	_ = p.hub.PublishStateRetained(agentID, statePayload)

	if rebuilt && onRec != nil {
		var prevTurn int64
		if turns, err := p.store.ListTurns(ctx, agentID, 1); err == nil && len(turns) > 0 {
			prevTurn = turns[0].ID
		}
		onRec(agentID, prevTurn)
	}

	go func() {
		defer p.watchWG.Done()
		p.watchCrash(proc, ac, preset)
	}()
	return forkedOK, nil
}

func (p *Pool) watchCrash(proc *agentProc, ac config.AgentConfig, preset config.PresetConfig) {
	<-proc.client.done
	if proc.stopping.Load() {
		return
	}

	p.mu.RLock()
	stopped := p.stopped
	baseBackoff := p.recoveryBackoff
	onReconcile := p.onReconcile
	p.mu.RUnlock()
	if stopped {
		return
	}

	ctx := context.Background()
	_ = p.store.UpdateAgentState(ctx, proc.agentID, "fault")
	sp, _ := json.Marshal(map[string]any{"agent": proc.agentID, "state": "fault"})
	_ = p.hub.PublishStateRetained(proc.agentID, sp)

	nextCrashes := proc.crashes + 1
	if nextCrashes > 3 {
		faultPayload, _ := json.Marshal(map[string]any{"agent": proc.agentID, "reason": "3 consecutive runtime crash failures"})
		ttl := 2
		_, _ = p.hub.Ingress(ctx, hub.IngressRequest{
			Topic:        "irq/critical/agent_fault",
			Sender:       "sys:kernel",
			GroundingTTL: &ttl,
			PayloadJSON:  string(faultPayload),
		})
		return
	}

	for attempt := 0; attempt < 3; attempt++ {
		if proc.stopping.Load() {
			return
		}
		p.mu.RLock()
		if p.stopped {
			p.mu.RUnlock()
			return
		}
		p.mu.RUnlock()
		// Exponential backoff: 1x, 3x, 9x (1s, 3s, 9s by default)
		mult := 1
		for i := 0; i < attempt; i++ {
			mult *= 3
		}
		time.Sleep(time.Duration(mult) * baseBackoff)
		if proc.stopping.Load() {
			return
		}
		_, err := p.bootProcess(ctx, proc.agentID, ac, preset, proc.worktreePath, proc.sessionID, "", nextCrashes, true)
		if err == nil {
			if onReconcile != nil {
				onReconcile()
			}
			return
		}
	}

	// 3 consecutive failures -> lock in Fault and emit irq/critical/agent_fault
	faultPayload, _ := json.Marshal(map[string]any{"agent": proc.agentID, "reason": "3 consecutive crash recovery failures"})
	ttl := 2
	_, _ = p.hub.Ingress(ctx, hub.IngressRequest{
		Topic:        "irq/critical/agent_fault",
		Sender:       "sys:kernel",
		GroundingTTL: &ttl,
		PayloadJSON:  string(faultPayload),
	})
}

func (p *Pool) RunTurn(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
	p.mu.RLock()
	proc, ok := p.procs[in.AgentID]
	p.mu.RUnlock()
	if !ok {
		// Lazy start if agent is configured but not yet started
		if err := p.StartAgent(ctx, in.AgentID); err != nil {
			return nil, fmt.Errorf("agent %q process not running: %w", in.AgentID, err)
		}
		p.mu.RLock()
		proc = p.procs[in.AgentID]
		p.mu.RUnlock()
	}

	var textBuf strings.Builder
	var itemSeq atomic.Int32
	itemSeq.Store(2)
	seenTouches := make(map[string]bool)
	var touchMu sync.Mutex

	recordTouch := func(path, op string) {
		if path == "" {
			return
		}
		key := op + ":" + path
		touchMu.Lock()
		if seenTouches[key] {
			touchMu.Unlock()
			return
		}
		seenTouches[key] = true
		touchMu.Unlock()
		_ = p.store.RecordFileTouch(context.Background(), in.TurnID, in.AgentID, path, op)
	}

	proc.client.setUpdateHandler(func(raw json.RawMessage) {
		if in.OnUpdate != nil {
			var decoded any
			if err := json.Unmarshal(raw, &decoded); err == nil {
				in.OnUpdate(decoded)
			}
		}

		var env struct {
			Update map[string]any `json:"update"`
		}
		if err := json.Unmarshal(raw, &env); err != nil || env.Update == nil {
			return
		}
		kind, _ := env.Update["sessionUpdate"].(string)
		seq := int(itemSeq.Add(1))
		switch kind {
		case "agent_message_chunk":
			if content, ok := env.Update["content"].(map[string]any); ok {
				if txt, _ := content["text"].(string); txt != "" {
					textBuf.WriteString(txt)
				}
			}
		case "agent_thought_chunk":
			if content, ok := env.Update["content"].(map[string]any); ok {
				if txt, _ := content["text"].(string); txt != "" {
					_, _ = p.store.AppendTranscript(context.Background(), store.TranscriptItem{
						TurnID: in.TurnID, AgentID: in.AgentID, ItemSeq: seq, Kind: "thought", ContentText: txt, RawJSON: string(raw),
					})
				}
			}
		case "tool_call", "tool_call_update":
			title, _ := env.Update["title"].(string)
			tcKind, _ := env.Update["kind"].(string)
			var contentText strings.Builder
			if arr, ok := env.Update["content"].([]any); ok {
				for _, el := range arr {
					if m, ok := el.(map[string]any); ok {
						if txt, _ := m["text"].(string); txt != "" {
							contentText.WriteString(txt)
						}
					}
				}
			}
			if locs, ok := env.Update["locations"].([]any); ok {
				op := "edit"
				if tcKind == "read" {
					op = "read"
				}
				for _, l := range locs {
					if lm, ok := l.(map[string]any); ok {
						if lp, _ := lm["path"].(string); lp != "" {
							recordTouch(lp, op)
						}
					}
				}
			}
			itemKind := "tool_call"
			if kind == "tool_call_update" || contentText.Len() > 0 {
				itemKind = "tool_result"
			}
			body := contentText.String()
			if body == "" {
				body = title
			}
			_, _ = p.store.AppendTranscript(context.Background(), store.TranscriptItem{
				TurnID: in.TurnID, AgentID: in.AgentID, ItemSeq: seq, Kind: itemKind, ToolName: title, ContentText: body, RawJSON: string(raw),
			})
		case "plan":
			_, _ = p.store.AppendTranscript(context.Background(), store.TranscriptItem{
				TurnID: in.TurnID, AgentID: in.AgentID, ItemSeq: seq, Kind: "plan", ContentText: string(raw), RawJSON: string(raw),
			})
		}
	})
	defer proc.client.setUpdateHandler(nil)

	res, err := proc.client.call(ctx, "session/prompt", map[string]any{
		"sessionId": proc.sessionID,
		"prompt": []map[string]any{
			{"type": "text", "text": in.Prompt},
		},
	})
	if err != nil {
		return nil, err
	}

	var parsed struct {
		StopReason string `json:"stopReason"`
		Usage      struct {
			InputTokens  int `json:"inputTokens"`
			CachedTokens int `json:"cachedTokens"`
			OutputTokens int `json:"outputTokens"`
		} `json:"usage"`
	}
	_ = json.Unmarshal(res, &parsed)

	if textBuf.Len() > 0 {
		_, _ = p.store.AppendTranscript(context.Background(), store.TranscriptItem{
			TurnID:      in.TurnID,
			AgentID:     in.AgentID,
			ItemSeq:     int(itemSeq.Add(1)),
			Kind:        "agent_text",
			ContentText: textBuf.String(),
		})
	}

	// Combine git dirty files into file_touches (PRD §7.1)
	if ag, err := p.store.GetAgent(context.Background(), in.AgentID); err == nil {
		var sshArgs []string
		if ac, ok := p.cfg.Agents[in.AgentID]; ok {
			sshArgs = ac.SSHArgs
		}
		if dirty, err := gitutil.DirtyFiles(context.Background(), ag.Host, ag.WorktreePath, sshArgs); err == nil {
			for _, f := range dirty {
				recordTouch(f, "git_dirty")
			}
		}
	}

	// Successful turn resets consecutive crash counter
	p.mu.Lock()
	if cur, ok := p.procs[in.AgentID]; ok && cur == proc {
		cur.crashes = 0
	}
	p.mu.Unlock()

	return &reconcile.TurnOutput{
		TurnID:       in.TurnID,
		AgentID:      in.AgentID,
		StopReason:   parsed.StopReason,
		AgentText:    textBuf.String(),
		InputTokens:  parsed.Usage.InputTokens,
		CachedTokens: parsed.Usage.CachedTokens,
		OutputTokens: parsed.Usage.OutputTokens,
	}, nil
}

func (p *Pool) CancelTurn(ctx context.Context, agentID string) error {
	p.mu.RLock()
	proc, ok := p.procs[agentID]
	p.mu.RUnlock()
	if !ok {
		return nil
	}
	return proc.client.notify("session/cancel", map[string]any{"sessionId": proc.sessionID})
}

func (p *Pool) Spawn(ctx context.Context, parentID string, req mcp.SpawnRequest) (*mcp.SpawnResult, error) {
	parent, err := p.store.GetAgent(ctx, parentID)
	if err != nil {
		return nil, err
	}
	if _, err := p.store.GetAgent(ctx, req.Name); err == nil {
		return nil, fmt.Errorf("[EINVAL] agent %q already exists", req.Name)
	}

	p.mu.RLock()
	parentProc := p.procs[parentID]
	p.mu.RUnlock()
	if parentProc == nil || parentProc.stopping.Load() {
		return nil, fmt.Errorf("cannot inherit permission mode from inactive parent %q", parentID)
	}
	presetName := req.Mode
	forkFromSession := ""
	if req.Mode == "fork_self" {
		// Walk parent_id chain to find the concrete preset name across nested forks (A -> B -> C).
		cur := parent
		for strings.HasPrefix(cur.Preset, "fork:") && cur.ParentID != "" {
			next, err := p.store.GetAgent(ctx, cur.ParentID)
			if err != nil {
				break
			}
			cur = next
		}
		presetName = cur.Preset
		forkFromSession = parent.ACPSessionID
	}
	preset, ok := p.cfg.Presets[presetName]
	if !ok {
		return nil, fmt.Errorf("[EINVAL] preset %q not found", presetName)
	}

	wtPath := p.cfg.Instance.WorkspaceAbs
	branch := ""
	if req.Worktree == "isolated" {
		wtPath, branch, err = gitutil.CreateWorktree(ctx, p.cfg.Instance.WorkspaceAbs, req.Name)
		if err != nil {
			return nil, err
		}
	}

	var exp *int64
	if req.TTLSec > 0 {
		v := time.Now().Add(time.Duration(req.TTLSec) * time.Second).UnixMilli()
		exp = &v
	}

	storedPreset := presetName
	if req.Mode == "fork_self" {
		storedPreset = "fork:" + parentID
	}
	childAC := config.AgentConfig{
		ID:             req.Name,
		Preset:         presetName,
		Worktree:       req.Worktree,
		PermissionMode: parentProc.permMode,
		MaxTurns:       req.MaxTurns,
		Host:           "local",
		Capabilities:   req.Capabilities,
	}
	if err := p.store.UpsertAgent(ctx, store.Agent{
		ID:           req.Name,
		ParentID:     parentID,
		Preset:       storedPreset,
		Host:         "local",
		WorktreeMode: req.Worktree,
		WorktreePath: wtPath,
		GitBranch:    branch,
		State:        "idle",
		Capabilities: req.Capabilities,
		MaxTurns:     req.MaxTurns,
		ExpiresAt:    exp,
	}); err != nil {
		return nil, err
	}
	if err := p.store.ApplyWatch(ctx, req.Name, []config.SubscriptionConfig{
		{Filter: "inbox/" + req.Name, Wake: true}, {Filter: "irq/critical/#", Wake: true},
	}, nil, nil); err != nil {
		_ = p.store.UpdateAgentState(ctx, req.Name, "stopped")
		return nil, err
	}
	forkedOK, err := p.bootProcess(ctx, req.Name, childAC, preset, wtPath, "", forkFromSession, 0, false)
	if err != nil {
		_ = p.store.UpdateAgentState(ctx, req.Name, "stopped")
		// Preserve the checkout even if startup failed or the turn budget expired.
		return nil, err
	}
	return &mcp.SpawnResult{
		AgentID:      req.Name,
		WorktreePath: wtPath,
		Branch:       branch,
		Forked:       forkedOK,
	}, nil
}

func (p *Pool) HandleAgentExpired(ctx context.Context, ag store.Agent) {
	p.mu.Lock()
	if p.expiredDone[ag.ID] {
		p.mu.Unlock()
		return
	}
	p.expiredDone[ag.ID] = true
	proc, ok := p.procs[ag.ID]
	if ok {
		proc.stopping.Store(true)
		delete(p.procs, ag.ID)
	}
	p.mu.Unlock()
	if ok {
		proc.client.close()
	}
	// Preserve the checkout even if startup failed or the turn budget expired.
	// Refund unused turns back to parent (PRD §5.8)
	if ag.ParentID != "" {
		rem := ag.MaxTurns - ag.TurnsUsed
		if rem > 0 {
			_ = p.store.AdjustAgentTurns(ctx, ag.ParentID, 0, rem, nil)
		}
	}
}

func (p *Pool) StopAll(ctx context.Context) error {
	p.mu.Lock()
	p.stopped = true
	procs := make([]*agentProc, 0, len(p.procs))
	for id, pr := range p.procs {
		pr.stopping.Store(true)
		procs = append(procs, pr)
		delete(p.procs, id)
	}
	p.mu.Unlock()

	for _, pr := range procs {
		pr.client.close()
		_ = p.store.UpdateAgentState(ctx, pr.agentID, "stopped")
	}
	p.watchWG.Wait()
	return nil
}

func xidHexShort() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
