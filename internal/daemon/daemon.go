package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/gitutil"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type Daemon struct {
	cfg        *config.Config
	cfgPath    string
	paths      config.Paths
	aedBinPath string

	lock   *InstanceLock
	store  *store.Store
	hub    *hub.Hub
	pool   *harness.Pool
	mcpSrv *mcp.Server
	rec    *reconcile.Reconciler
	ln     net.Listener
	mcpLn  net.Listener

	mu           sync.Mutex
	shutdownFunc context.CancelFunc
	permWatchers map[int]chan harness.PermissionRequest
	nextPermWID  int

	reloadMu           sync.Mutex
	appliedStaticTurns map[string]int
}

func New(cfgPath, aedBinPath string) (*Daemon, error) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, err
	}
	paths, err := config.ResolvePaths(cfg.Instance.WorkspaceAbs)
	if err != nil {
		return nil, err
	}
	if aedBinPath == "" {
		if exe, err := os.Executable(); err == nil {
			aedBinPath = exe
		} else {
			aedBinPath = "aed"
		}
	}
	return &Daemon{
		cfg:          cfg,
		cfgPath:      cfg.ConfigPath,
		paths:        paths,
		aedBinPath:   aedBinPath,
		permWatchers: make(map[int]chan harness.PermissionRequest),
	}, nil
}

func (d *Daemon) Paths() config.Paths { return d.paths }

func (d *Daemon) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	d.mu.Lock()
	d.shutdownFunc = cancel
	d.mu.Unlock()

	// 1. Acquire single-instance flock
	lock, err := AcquireInstanceLock(d.paths.LockFile)
	if err != nil {
		return err
	}
	d.lock = lock
	defer lock.Release()

	// 2. Prepare runtime dir (0700) and .aed/run symlink
	if err := os.MkdirAll(d.paths.RuntimeDir, 0o700); err != nil {
		return fmt.Errorf("mkdir runtime dir: %w", err)
	}
	_ = os.Chmod(d.paths.RuntimeDir, 0o700)
	_ = os.Remove(d.paths.RunLink)
	_ = os.Symlink(d.paths.RuntimeDir, d.paths.RunLink)

	// 3. Open SQLite store
	st, err := store.Open(d.paths.StateDB)
	if err != nil {
		return err
	}
	d.store = st
	defer st.Close()

	// 4. Start embedded Mochi MQTT hub
	hb, err := hub.New(d.cfg, st, d.paths)
	if err != nil {
		return err
	}
	if err := hb.Start(runCtx); err != nil {
		return err
	}
	d.hub = hb
	defer hb.Close()

	// 5. Wire Pool, Reconciler, MCP Server
	d.mcpSrv = mcp.New(d.cfg, st, hb, nil, nil)
	d.pool = harness.NewPool(d.cfg, st, hb, d.paths, d.mcpSrv, d.aedBinPath)
	gitSampler := func(gctx context.Context, ag store.Agent) (*store.GitAnchor, error) {
		var sshArgs []string
		if ac, ok := d.cfg.Agents[ag.ID]; ok {
			sshArgs = ac.SSHArgs
		}
		return gitutil.SampleAnchor(gctx, ag.Host, ag.WorktreePath, sshArgs)
	}
	d.rec = reconcile.New(d.cfg, st, hb, d.pool, gitSampler)
	d.mcpSrv = mcp.New(d.cfg, st, hb, d.rec, d.pool)
	d.pool.SetMCPServer(d.mcpSrv)
	d.pool.SetOnRecovery(d.rec.SetRecoveryNotice)
	d.pool.SetOnReconcile(d.rec.TriggerReconcile)
	d.rec.SetOnAgentExpired(d.pool.HandleAgentExpired)
	d.pool.SetPermissionForwarder(d.broadcastPermissionRequest)

	// 6. Suspend persisted agents that have no runtime config (such as dynamic
	// spawned children from a previous instance) before scheduling or master checks.
	if err := d.suspendUnconfiguredAgents(runCtx); err != nil {
		return err
	}

	// 7. Ensure role/master lease exists
	masterLease, err := st.GetLease(runCtx, "role/master")
	if err != nil || masterLease.Holder == "" {
		masterLease, err = st.ForceSetMaster(runCtx, d.cfg.Instance.InitialMaster)
		if err != nil {
			return err
		}
		d.recordMasterPivot(runCtx, "", masterLease.Holder, masterLease.Epoch)
	}
	if snap, err := json.Marshal(map[string]any{"holder": masterLease.Holder, "epoch": masterLease.Epoch}); err == nil {
		_ = hb.PublishRetained("sys/instance/master", snap)
	}

	// 8. Open worker-only mcp.sock BEFORE starting autostart agents so mcp-stdio children can connect immediately (P0-4)
	_ = os.Remove(d.paths.MCPSock)
	mcpLn, err := net.Listen("unix", d.paths.MCPSock)
	if err != nil {
		return fmt.Errorf("listen mcp.sock: %w", err)
	}
	_ = os.Chmod(d.paths.MCPSock, 0o600)
	d.mcpLn = mcpLn
	defer func() {
		_ = mcpLn.Close()
		_ = os.Remove(d.paths.MCPSock)
	}()

	var acceptWG sync.WaitGroup
	acceptLoop := func(l net.Listener, mcpOnly bool) {
		acceptWG.Add(1)
		go func() {
			defer acceptWG.Done()
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				acceptWG.Add(1)
				go func(c net.Conn) {
					defer acceptWG.Done()
					d.handleConn(runCtx, c, mcpOnly)
				}(conn)
			}
		}()
	}
	acceptLoop(mcpLn, true)

	// 9. Register all configured static agents & start autostart=true agents (dock at Idle, 0 tokens)
	for id, ac := range d.cfg.Agents {
		wtPath := d.cfg.Instance.WorkspaceAbs
		if ac.Host != "" && ac.Host != "local" {
			wtPath = ac.RemoteWorkspace
		} else if ac.Worktree == "isolated" {
			wtPath = filepath.Join(d.paths.WorktreesDir, id)
		}
		if err := st.UpsertAgent(runCtx, store.Agent{
			ID:           id,
			Preset:       ac.Preset,
			Host:         ac.Host,
			WorktreeMode: ac.Worktree,
			WorktreePath: wtPath,
			State:        "stopped",
			Capabilities: ac.Capabilities,
			MaxTurns:     ac.MaxTurns,
		}); err != nil {
			return err
		}
		if err := st.ApplyWatch(runCtx, id, ac.Subscriptions, nil, nil); err != nil {
			return err
		}
	}
	var startWG sync.WaitGroup
	for id, ac := range d.cfg.Agents {
		if ac.Autostart {
			startWG.Add(1)
			go func(agentID string) {
				defer startWG.Done()
				if err := d.pool.StartAgent(runCtx, agentID); err != nil {
					_ = st.UpdateAgentState(runCtx, agentID, "fault")
				}
			}(id)
		}
	}
	startWG.Wait()

	// 10. Start wake reconciler
	if err := d.rec.Start(runCtx); err != nil {
		_ = d.pool.StopAll(context.Background())
		return err
	}

	// 11. Open control-plane run.sock LAST so daemon.IsRunning() becomes true only once all autostart agents are ready
	_ = os.Remove(d.paths.RunSock)
	ln, err := net.Listen("unix", d.paths.RunSock)
	if err != nil {
		return fmt.Errorf("listen run.sock: %w", err)
	}
	_ = os.Chmod(d.paths.RunSock, 0o600)
	d.ln = ln
	defer func() {
		_ = ln.Close()
		_ = os.Remove(d.paths.RunSock)
	}()
	acceptLoop(ln, false)

	<-runCtx.Done()

	// Graceful shutdown
	_ = ln.Close()
	_ = mcpLn.Close()
	d.rec.Stop()
	_ = d.pool.StopAll(context.Background())
	acceptWG.Wait()
	return nil
}

func (d *Daemon) suspendUnconfiguredAgents(ctx context.Context) error {
	agents, err := d.store.ListAgents(ctx)
	if err != nil {
		return err
	}
	for _, ag := range agents {
		if _, configured := d.cfg.Agents[ag.ID]; configured {
			continue
		}
		if err := d.store.SuspendUnconfiguredAgent(ctx, ag.ID); err != nil {
			return err
		}
		if ag.State == "stopped" {
			continue
		}
		reason := "missing runtime config on startup"
		payload, _ := json.Marshal(map[string]any{
			"agent":         ag.ID,
			"parent_id":     ag.ParentID,
			"state":         "stopped",
			"reason":        reason,
			"worktree_path": ag.WorktreePath,
		})
		ttl0 := 0
		if _, err := d.hub.Ingress(ctx, hub.IngressRequest{
			Topic:        "sys/agent/" + ag.ID + "/suspended",
			Sender:       "sys:kernel",
			GroundingTTL: &ttl0,
			PayloadJSON:  string(payload),
		}); err != nil {
			return fmt.Errorf("record startup diagnostic for %s: %w", ag.ID, err)
		}
		statePayload, _ := json.Marshal(map[string]any{
			"agent":  ag.ID,
			"state":  "stopped",
			"reason": reason,
		})
		_ = d.hub.PublishStateRetained(ag.ID, statePayload)
	}
	return nil
}

type masterPivotRecord struct {
	From      string `json:"from"`
	To        string `json:"to"`
	Epoch     int64  `json:"epoch"`
	AfterTurn int64  `json:"after_turn"`
}

func (d *Daemon) recordMasterPivot(ctx context.Context, from, to string, epoch int64) {
	var list []masterPivotRecord
	if raw, err := d.store.GetMeta(ctx, "master_pivots"); err == nil {
		_ = json.Unmarshal([]byte(raw), &list)
	}
	var lastTurn int64
	if turns, err := d.store.ListTurns(ctx, "", 1); err == nil && len(turns) > 0 {
		lastTurn = turns[0].ID
	}
	list = append(list, masterPivotRecord{From: from, To: to, Epoch: epoch, AfterTurn: lastTurn})
	b, _ := json.Marshal(list)
	_ = d.store.SetMeta(ctx, "master_pivots", string(b))
}

func (d *Daemon) broadcastPermissionRequest(req harness.PermissionRequest) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ch := range d.permWatchers {
		select {
		case ch <- req:
		default:
		}
	}
}

func (d *Daemon) addPermWatcher() (int, chan harness.PermissionRequest) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.nextPermWID++
	id := d.nextPermWID
	ch := make(chan harness.PermissionRequest, 16)
	d.permWatchers[id] = ch
	return id, ch
}

func (d *Daemon) removePermWatcher(id int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if ch, ok := d.permWatchers[id]; ok {
		close(ch)
		delete(d.permWatchers, id)
	}
}
