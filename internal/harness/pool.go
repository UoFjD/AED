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
	procs           map[string]*agentProc
	tokens          map[string]string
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
		tokens:          make(map[string]string),
		recoveryBackoff: 1 * time.Second,
	}
}

func (p *Pool) SetMCPServer(srv *mcp.Server)                { p.mu.Lock(); p.mcpSrv = srv; p.mu.Unlock() }
func (p *Pool) SetRecoveryBackoff(d time.Duration)          { p.mu.Lock(); p.recoveryBackoff = d; p.mu.Unlock() }
func (p *Pool) SetOnRecovery(fn func(string, int64))        { p.mu.Lock(); p.onRecovery = fn; p.mu.Unlock() }
func (p *Pool) SetOnReconcile(fn func())                    { p.mu.Lock(); p.onReconcile = fn; p.mu.Unlock() }
func (p *Pool) SetPermissionForwarder(fn func(PermissionRequest)) { p.permBroker.SetForwarder(fn) }
func (p *Pool) PermissionBroker() *PermissionBroker         { return p.permBroker }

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
		wtPath, branch, err = gitutil.CreateWorktree(ctx, p.cfg.Instance.WorkspaceAbs, agentID)
		if err != nil {
			return err
		}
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
	for _, sub := range ac.Subscriptions {
		if err := p.store.SetSubscription(ctx, agentID, sub.Filter, sub.Wake, 0); err != nil {
			return err
		}
	}

	return p.bootProcess(ctx, agentID, ac, preset, wtPath, "", "")
}

func (p *Pool) bootProcess(
	ctx context.Context,
	agentID string,
	ac config.AgentConfig,
	preset config.PresetConfig,
	wtPath string,
	resumeSessionID string,
	forkFromSessionID string,
) error {
	cmdName := preset.Command
	cmdArgs := append([]string(nil), preset.Args...)
	cmdDir := wtPath
	remoteSock := ""

	if ac.Host != "" && ac.Host != "local" {
		p.mu.RLock()
		launcher := p.sshLauncher
		p.mu.RUnlock()
		if launcher != nil {
			cmdName, cmdArgs, remoteSock = launcher(ac, p.paths.RunSock, preset)
		} else {
			cmdName, cmdArgs, remoteSock = defaultSSHCommand(ac, p.paths.RunSock, preset)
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
			var env struct {
				ServerID string          `json:"serverId"`
				Message  json.RawMessage `json:"message"`
			}
			if err := json.Unmarshal(params, &env); err != nil {
				return nil, &rpcErrObj{Code: -32602, Message: err.Error()}
			}
			p.mu.RLock()
			srv := p.mcpSrv
			p.mu.RUnlock()
			if srv == nil {
				return nil, &rpcErrObj{Code: -32000, Message: "mcp server unavailable"}
			}
			respBytes, err := srv.HandleJSONRPC(rctx, agentID, env.Message)
			if err != nil {
				return nil, &rpcErrObj{Code: -32000, Message: err.Error()}
			}
			var decoded any
			_ = json.Unmarshal(respBytes, &decoded)
			return decoded, nil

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

	cl, err := startACPClient(ctx, agentID, cmdDir, cmdName, cmdArgs, reqHandler)
	if err != nil {
		return err
	}

	initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	caps, err := cl.initialize(initCtx)
	if err != nil {
		cl.close()
		return fmt.Errorf("acp initialize %s: %w", agentID, err)
	}

	// Build dual MCP injection config (PRD §7.1)
	var mcpServers []map[string]any
	if caps.MCPACP {
		mcpServers = []map[string]any{
			{"type": "acp", "name": "aed", "serverId": "aed:" + agentID},
		}
	} else {
		aedBin := p.aedBinPath
		sockForMCP := p.paths.RunSock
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
				"args":    []string{"mcp-stdio", "--sock", sockForMCP, "--agent", agentID, "--token", tok},
				"env":     []any{},
			},
		}
	}

	sessID := ""
	rebuilt := false

	// Attempt session/fork if requested
	if forkFromSessionID != "" && caps.ForkSession {
		if res, err := cl.call(initCtx, "session/fork", map[string]any{
			"sessionId":  forkFromSessionID,
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		}); err == nil {
			var s struct{ SessionID string `json:"sessionId"` }
			_ = json.Unmarshal(res, &s)
			sessID = s.SessionID
		}
	}

	// Attempt session/load or session/resume when recovering
	if sessID == "" && resumeSessionID != "" {
		if res, err := cl.call(initCtx, "session/load", map[string]any{
			"sessionId":  resumeSessionID,
			"cwd":        wtPath,
			"mcpServers": mcpServers,
		}); err == nil {
			var s struct{ SessionID string `json:"sessionId"` }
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
			var s struct{ SessionID string `json:"sessionId"` }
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
			return fmt.Errorf("acp session/new %s: %w", agentID, err)
		}
		var s struct{ SessionID string `json:"sessionId"` }
		_ = json.Unmarshal(res, &s)
		sessID = s.SessionID
	}

	proc := &agentProc{
		agentID:      agentID,
		client:       cl,
		caps:         caps,
		sessionID:    sessID,
		worktreePath: wtPath,
		remoteSock:   remoteSock,
		permMode:     permMode,
	}

	p.mu.Lock()
	if old, exists := p.procs[agentID]; exists {
		proc.crashes = old.crashes
		old.stopping.Store(true)
	}
	p.procs[agentID] = proc
	onRec := p.onRecovery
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

	go p.watchCrash(proc, ac, preset)
	return nil
}

func (p *Pool) watchCrash(proc *agentProc, ac config.AgentConfig, preset config.PresetConfig) {
	<-proc.client.done
	if proc.stopping.Load() {
		return
	}

	ctx := context.Background()
	_ = p.store.UpdateAgentState(ctx, proc.agentID, "fault")
	sp, _ := json.Marshal(map[string]any{"agent": proc.agentID, "state": "fault"})
	_ = p.hub.PublishStateRetained(proc.agentID, sp)

	p.mu.RLock()
	baseBackoff := p.recoveryBackoff
	onReconcile := p.onReconcile
	p.mu.RUnlock()

	for attempt := 0; attempt < 3; attempt++ {
		if proc.stopping.Load() {
			return
		}
		// Exponential backoff: 1x, 3x, 9x (1s, 3s, 9s by default)
		mult := 1
		for i := 0; i < attempt; i++ {
			mult *= 3
		}
		time.Sleep(time.Duration(mult) * baseBackoff)
		if proc.stopping.Load() {
			return
		}
		err := p.bootProcess(ctx, proc.agentID, ac, preset, proc.worktreePath, proc.sessionID, "")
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

	presetName := req.Mode
	forkFromSession := ""
	if req.Mode == "fork_self" {
		presetName = parent.Preset
		if strings.HasPrefix(presetName, "fork:") {
			presetName = strings.TrimPrefix(presetName, "fork:")
		}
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
		PermissionMode: "auto_worktree",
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
	_ = p.store.SetSubscription(ctx, req.Name, "inbox/"+req.Name, true, 0)
	_ = p.store.SetSubscription(ctx, req.Name, "irq/critical/#", true, 0)

	if err := p.bootProcess(ctx, req.Name, childAC, preset, wtPath, "", forkFromSession); err != nil {
		_ = p.store.UpdateAgentState(ctx, req.Name, "stopped")
		return nil, err
	}
	return &mcp.SpawnResult{
		AgentID:      req.Name,
		WorktreePath: wtPath,
		Branch:       branch,
		Forked:       forkFromSession != "",
	}, nil
}

func (p *Pool) HandleAgentExpired(ctx context.Context, ag store.Agent) {
	p.mu.Lock()
	proc, ok := p.procs[ag.ID]
	if ok {
		proc.stopping.Store(true)
		delete(p.procs, ag.ID)
	}
	p.mu.Unlock()
	if ok {
		proc.client.close()
	}
	if ag.WorktreeMode == "isolated" && ag.Host == "local" {
		_ = gitutil.RemoveWorktree(ctx, p.cfg.Instance.WorkspaceAbs, ag.ID)
	}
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
	return nil
}

func defaultSSHCommand(ac config.AgentConfig, localRunSock string, preset config.PresetConfig) (string, []string, string) {
	target := strings.TrimPrefix(ac.Host, "ssh://")
	remoteSock := fmt.Sprintf("/tmp/aed-%s-%s.sock", ac.ID, xidHexShort())
	var cmdParts []string
	cmdParts = append(cmdParts, preset.Command)
	cmdParts = append(cmdParts, preset.Args...)
	quotedCmd := make([]string, len(cmdParts))
	for i, part := range cmdParts {
		quotedCmd[i] = gitutil.ShellQuote(part)
	}
	remoteCmd := fmt.Sprintf("cd %s && exec %s", gitutil.ShellQuote(ac.RemoteWorkspace), strings.Join(quotedCmd, " "))
	args := []string{"-o", "ExitOnForwardFailure=yes", "-R", remoteSock + ":" + localRunSock}
	args = append(args, ac.SSHArgs...)
	args = append(args, target, remoteCmd)
	return "ssh", args, remoteSock
}

func xidHexShort() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
