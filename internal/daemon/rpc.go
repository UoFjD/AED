package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

type rpcReq struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

type rpcResp struct {
	OK     bool   `json:"ok"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

type StatusResult struct {
	Adapters           map[string]harness.AdapterStatus `json:"adapters,omitempty"`
	Instance           string                           `json:"instance"`
	Flatlined          bool                             `json:"flatlined"`
	Master             *store.Lease                     `json:"master"`
	Agents             []store.Agent                    `json:"agents"`
	Leases             []store.Lease                    `json:"leases"`
	OpenObligations    []store.Obligation               `json:"open_obligations"`
	PendingPermissions []harness.PermissionRequest      `json:"pending_permissions"`
	LatestSeq          int64                            `json:"latest_seq"`
	Verbose            *VerboseStatus                   `json:"verbose,omitempty"`
}

type VerboseStatus struct {
	DatabaseBytes int64                         `json:"database_bytes"`
	WALBytes      int64                         `json:"wal_bytes"`
	Limits        *InstanceLimitsStatus         `json:"limits,omitempty"`
	Agents        map[string]AgentVerboseStatus `json:"agents"`
}

type InstanceLimitsStatus struct {
	MaxConcurrentTurns int `json:"max_concurrent_turns"`
	RunningTurns       int `json:"running_turns"`
	MaxTotalTurns      int `json:"max_total_turns"`
	TotalTurns         int `json:"total_turns"`
}

type AgentVerboseStatus struct {
	ReportedModel  string               `json:"reported_model"`
	RemainingTurns int                  `json:"remaining_turns"`
	Subscriptions  []store.Subscription `json:"subscriptions,omitempty"`
	ActiveWaits    []store.Wait         `json:"active_waits,omitempty"`
	LastTurn       *StatusTurn          `json:"last_turn,omitempty"`
}

type StatusTurn struct {
	ID           int64   `json:"id"`
	Status       string  `json:"status"`
	WakeType     string  `json:"wake_type,omitempty"`
	WaitID       string  `json:"wait_id,omitempty"`
	TriggerSeqs  []int64 `json:"trigger_seqs,omitempty"`
	InheritedTTL int     `json:"inherited_ttl"`
	InputTokens  int     `json:"input_tokens"`
	CachedTokens int     `json:"cached_tokens"`
	OutputTokens int     `json:"output_tokens"`
	StopReason   string  `json:"stop_reason,omitempty"`
	StartedAt    int64   `json:"started_at"`
	EndedAt      *int64  `json:"ended_at,omitempty"`
}

type HistoryTurn struct {
	Turn      store.Turn             `json:"turn"`
	Items     []store.TranscriptItem `json:"items"`
	PivotFrom string                 `json:"pivot_from,omitempty"`
}

type ReloadChange struct {
	AgentID     string `json:"agent_id"`
	OldMaxTurns int    `json:"old_max_turns"`
	NewMaxTurns int    `json:"new_max_turns"`
}

type ReloadResult struct {
	Changes []ReloadChange `json:"changes"`
}

func configEqualExceptStaticTurns(a, b *config.Config) bool {
	ac := *a
	bc := *b
	ac.Agents = make(map[string]config.AgentConfig, len(a.Agents))
	for id, ag := range a.Agents {
		ag.MaxTurns = 0
		ac.Agents[id] = ag
	}
	bc.Agents = make(map[string]config.AgentConfig, len(b.Agents))
	for id, ag := range b.Agents {
		ag.MaxTurns = 0
		bc.Agents[id] = ag
	}
	return reflect.DeepEqual(ac, bc)
}

func (d *Daemon) rpcReload(ctx context.Context, requestedPath string) (*ReloadResult, error) {
	d.reloadMu.Lock()
	defer d.reloadMu.Unlock()

	if requestedPath == "" || filepath.Clean(requestedPath) != filepath.Clean(d.cfgPath) {
		return nil, fmt.Errorf("up.reload config path %q does not match daemon config %q", requestedPath, d.cfgPath)
	}
	loaded, err := config.Load(d.cfgPath)
	if err != nil {
		return nil, fmt.Errorf("reload config: %w", err)
	}
	if !configEqualExceptStaticTurns(d.cfg, loaded) {
		return nil, fmt.Errorf("configuration changed outside static max_turns; restart required")
	}

	applied := d.appliedStaticTurns
	if applied == nil {
		applied = make(map[string]int, len(d.cfg.Agents))
		for id, ac := range d.cfg.Agents {
			applied[id] = ac.MaxTurns
		}
		d.appliedStaticTurns = applied
	}

	changes := make([]ReloadChange, 0)
	deltas := make(map[string]int)
	for id, ac := range loaded.Agents {
		old, ok := applied[id]
		if !ok {
			return nil, fmt.Errorf("agent membership changed; restart required")
		}
		if ac.MaxTurns == old {
			continue
		}
		deltas[id] = ac.MaxTurns - old
		changes = append(changes, ReloadChange{AgentID: id, OldMaxTurns: old, NewMaxTurns: ac.MaxTurns})
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].AgentID < changes[j].AgentID })
	if len(deltas) == 0 {
		return &ReloadResult{Changes: changes}, nil
	}
	if err := d.store.AdjustStaticTurnLimits(ctx, deltas); err != nil {
		return nil, fmt.Errorf("adjust static turn limits: %w", err)
	}
	for id, delta := range deltas {
		applied[id] += delta
	}
	d.rec.TriggerReconcile()
	return &ReloadResult{Changes: changes}, nil
}

func (d *Daemon) handleConn(ctx context.Context, conn net.Conn, mcpOnly bool) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	var writeMu sync.Mutex
	writeLine := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = conn.Write(append(b, '\n'))
		return err
	}

	// Subscriptions and ACP prompts own a one-way connection after their
	// first request. Stop waiting when the peer closes its write side.
	streamContext := func() (context.Context, context.CancelFunc) {
		streamCtx, cancel := context.WithCancel(ctx)
		go func() { sc.Scan(); cancel() }()
		return streamCtx, cancel
	}

	for sc.Scan() {
		var req rpcReq
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = writeLine(rpcResp{OK: false, Error: "invalid json: " + err.Error()})
			continue
		}
		if mcpOnly && req.Method != "mcp.rpc" {
			_ = writeLine(rpcResp{OK: false, Error: fmt.Sprintf("method %q not allowed on mcp socket", req.Method)})
			continue
		}

		switch req.Method {
		case "status":
			var p struct {
				Verbose bool `json:"verbose"`
			}
			if len(req.Params) > 0 {
				_ = json.Unmarshal(req.Params, &p)
			}
			res, err := d.rpcStatus(ctx, p.Verbose)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: res})
			}

		case "up.reload":
			var p struct {
				ConfigPath string `json:"config_path"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			res, err := d.rpcReload(ctx, p.ConfigPath)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: res})
			}

		case "down":
			_ = writeLine(rpcResp{OK: true, Result: map[string]bool{"stopping": true}})
			d.mu.Lock()
			sf := d.shutdownFunc
			d.mu.Unlock()
			if sf != nil {
				sf()
			}
			return

		case "pub":
			var p struct {
				Topic       string `json:"topic"`
				PayloadJSON string `json:"payload_json"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			res, err := d.hub.Ingress(ctx, hub.IngressRequest{
				Topic:       p.Topic,
				Sender:      "human:cli",
				PayloadJSON: p.PayloadJSON,
			})
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]any{"seq": res.Event.Seq, "ttl": res.Event.GroundingTTL}})
			}

		case "sub":
			var p struct {
				Filter   string `json:"filter"`
				SinceSeq *int64 `json:"since_seq"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Filter == "" {
				p.Filter = "#"
			}
			subCtx, cancel := streamContext()
			defer cancel()
			d.serveSub(subCtx, p.Filter, p.SinceSeq, writeLine)
			return

		case "master.get":
			l, err := d.store.GetLease(ctx, "role/master")
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: l})
			}

		case "master.set":
			var p struct {
				AgentID string `json:"agent_id"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil || p.AgentID == "" {
				_ = writeLine(rpcResp{OK: false, Error: "agent_id required"})
				continue
			}
			if _, err := d.store.GetAgent(ctx, p.AgentID); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: fmt.Sprintf("agent %q not found", p.AgentID)})
				continue
			}
			prevHolder := ""
			if prev, err := d.store.GetLease(ctx, "role/master"); err == nil {
				prevHolder = prev.Holder
			}
			l, err := d.store.ForceSetMaster(ctx, p.AgentID)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			d.recordMasterPivot(ctx, prevHolder, l.Holder, l.Epoch)
			if snap, err := json.Marshal(map[string]any{"holder": l.Holder, "epoch": l.Epoch}); err == nil {
				_ = d.hub.PublishRetained("sys/instance/master", snap)
			}
			_ = writeLine(rpcResp{OK: true, Result: l})

		case "approve":
			var p struct {
				ReqID  string `json:"req_id"`
				Allow  bool   `json:"allow"`
				Reason string `json:"reason"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			if err := d.pool.ApprovePermission(ctx, p.ReqID, p.Allow, p.Reason); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]any{"req_id": p.ReqID, "allow": p.Allow}})
			}

		case "shock":
			var p struct {
				AgentID string `json:"agent_id"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			if err := d.rec.Shock(ctx, p.AgentID, p.Message); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]string{"shocked": p.AgentID}})
			}

		case "flatline":
			if err := d.rec.Flatline(ctx); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]bool{"flatlined": true}})
			}

		case "resume":
			if err := d.rec.Resume(ctx); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]bool{"flatlined": false}})
			}

		case "mcp.rpc":
			var p struct {
				AgentID string          `json:"agent_id"`
				Token   string          `json:"token"`
				Raw     json.RawMessage `json:"raw"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			if !d.pool.ValidateAgentToken(p.AgentID, p.Token) {
				_ = writeLine(rpcResp{OK: false, Error: "unauthorized mcp token"})
				continue
			}
			respBytes, err := d.mcpSrv.HandleJSONRPC(ctx, p.AgentID, p.Raw)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: json.RawMessage(respBytes)})
			}

		case "interrupted.list":
			turns, err := d.store.ListPendingInterruptedTurns(ctx)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			if turns == nil {
				turns = []store.Turn{}
			}
			_ = writeLine(rpcResp{OK: true, Result: turns})

		case "interrupted.ack":
			var p struct {
				TurnID int64 `json:"turn_id"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil || p.TurnID <= 0 {
				_ = writeLine(rpcResp{OK: false, Error: "turn_id required"})
				continue
			}
			turn, err := d.store.AcknowledgeInterruptedTurn(ctx, p.TurnID)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: turn})
			}

		case "acp.history":
			var p struct {
				SinceTurnID int64 `json:"since_turn_id"`
			}
			_ = json.Unmarshal(req.Params, &p)
			hist, err := d.buildMasterHistory(ctx, p.SinceTurnID)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: hist})
			}

		case "acp.prompt":
			var p struct {
				Text string `json:"text"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}
			promptCtx, cancel := streamContext()
			defer cancel()
			out, err := d.rec.QueueHumanPrompt(promptCtx, p.Text, func(upd any) {
				_ = writeLine(map[string]any{"type": "update", "data": upd})
			})
			if err != nil {
				_ = writeLine(map[string]any{"type": "error", "error": err.Error()})
			} else {
				_ = writeLine(map[string]any{"type": "done", "output": out})
			}
			return

		case "acp.cancel":
			if err := d.rec.CancelMasterTurn(ctx); err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
			} else {
				_ = writeLine(rpcResp{OK: true, Result: map[string]bool{"cancelled": true}})
			}

		case "acp.permissions":
			wid, ch := d.addPermWatcher()
			defer d.removePermWatcher(wid)
			_ = writeLine(rpcResp{OK: true, Result: map[string]bool{"watching": true}})
			for _, pending := range d.pool.PermissionBroker().ListPending() {
				_ = writeLine(pending)
			}
			for {
				select {
				case pr, ok := <-ch:
					if !ok {
						return
					}
					if err := writeLine(pr); err != nil {
						return
					}
				case <-ctx.Done():
					return
				}
			}

		default:
			_ = writeLine(rpcResp{OK: false, Error: "unknown method: " + req.Method})
		}
	}
}

// serveSub streams committed events from SQLite in seq order. The bounded hub
// subscription is only used as a coalescible wake hint so a slow subscriber can
// never cause committed events to be dropped or block ingress.
func (d *Daemon) serveSub(ctx context.Context, filter string, sinceSeq *int64, writeLine func(any) error) {
	const batchSize = 200

	initialMaxSeq, err := d.store.LatestSeq(ctx)
	if err != nil {
		_ = writeLine(rpcResp{OK: false, Error: err.Error()})
		return
	}
	hints, cancel := d.hub.SubscribeEvents(filter)
	defer cancel()

	cursor := initialMaxSeq
	if sinceSeq != nil {
		cursor = *sinceSeq
	}
	if err := writeLine(rpcResp{OK: true, Result: map[string]any{"subscribed": filter, "cursor": cursor}}); err != nil {
		return
	}

	for {
		for {
			if ctx.Err() != nil {
				return
			}
			rows, err := d.store.ListEventsSince(ctx, filter, cursor, batchSize)
			if err != nil {
				_ = writeLine(map[string]any{"type": "error", "error": err.Error(), "cursor": cursor})
				return
			}
			if len(rows) == 0 {
				break
			}
			for _, ev := range rows {
				if err := writeLine(ev); err != nil {
					return
				}
				cursor = ev.Seq
			}
			if len(rows) < batchSize {
				break
			}
		}

		select {
		case _, ok := <-hints:
			if !ok {
				return
			}
			for drain := true; drain; {
				select {
				case _, ok := <-hints:
					if !ok {
						return
					}
				default:
					drain = false
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

func (d *Daemon) rpcStatus(ctx context.Context, verbose bool) (*StatusResult, error) {
	master, _ := d.store.GetLease(ctx, "role/master")
	agents, err := d.store.ListAgents(ctx)
	if err != nil {
		return nil, err
	}
	leases, _ := d.store.ListActiveLeases(ctx, "")
	openO, _ := d.store.ListObligations(ctx, "open", "")
	claimedO, _ := d.store.ListObligations(ctx, "claimed", "")
	latestSeq, _ := d.store.LatestSeq(ctx)
	res := &StatusResult{
		Adapters:           d.pool.AdapterStatuses(),
		Instance:           d.cfg.Instance.Name,
		Flatlined:          d.rec.IsFlatlined(),
		Master:             master,
		Agents:             agents,
		Leases:             leases,
		OpenObligations:    append(openO, claimedO...),
		PendingPermissions: d.pool.PermissionBroker().ListPending(),
		LatestSeq:          latestSeq,
	}
	if !verbose {
		return res, nil
	}
	totalTurns, runningTurns, err := d.store.CountTurns(ctx)
	if err != nil {
		return nil, err
	}
	vs := &VerboseStatus{
		Limits: &InstanceLimitsStatus{
			MaxConcurrentTurns: d.cfg.Instance.MaxConcurrentTurns,
			RunningTurns:       runningTurns,
			MaxTotalTurns:      d.cfg.Instance.MaxTotalTurns,
			TotalTurns:         totalTurns,
		},
		Agents: make(map[string]AgentVerboseStatus, len(agents)),
	}
	if info, err := os.Stat(d.paths.StateDB); err == nil {
		vs.DatabaseBytes = info.Size()
	}
	if info, err := os.Stat(d.paths.StateDB + "-wal"); err == nil {
		vs.WALBytes = info.Size()
	}
	for _, ag := range agents {
		av := AgentVerboseStatus{
			ReportedModel:  "unknown",
			RemainingTurns: ag.MaxTurns - ag.TurnsUsed,
		}
		if av.RemainingTurns < 0 {
			av.RemainingTurns = 0
		}
		if subs, err := d.store.ListSubscriptions(ctx, ag.ID); err == nil {
			av.Subscriptions = subs
		}
		if waits, err := d.store.ListArmedWaits(ctx, ag.ID); err == nil {
			av.ActiveWaits = waits
		}
		if turns, err := d.store.ListTurns(ctx, ag.ID, 1); err == nil && len(turns) > 0 {
			t := turns[0]
			seqs := t.TriggerSeqs
			if len(seqs) > 32 {
				seqs = seqs[len(seqs)-32:]
			}
			av.LastTurn = &StatusTurn{
				ID:           t.ID,
				Status:       t.Status,
				WakeType:     t.WakeType,
				WaitID:       t.WaitID,
				TriggerSeqs:  seqs,
				InheritedTTL: t.InheritedTTL,
				InputTokens:  t.InputTokens,
				CachedTokens: t.CachedTokens,
				OutputTokens: t.OutputTokens,
				StopReason:   t.StopReason,
				StartedAt:    t.StartedAt,
				EndedAt:      t.EndedAt,
			}
		}
		vs.Agents[ag.ID] = av
	}
	res.Verbose = vs
	return res, nil
}

func (d *Daemon) buildMasterHistory(ctx context.Context, sinceTurnID int64) ([]HistoryTurn, error) {
	var pivots []masterPivotRecord
	if raw, err := d.store.GetMeta(ctx, "master_pivots"); err == nil {
		_ = json.Unmarshal([]byte(raw), &pivots)
	}
	masterAtTurn := func(turnID int64) string {
		holder := d.cfg.Instance.InitialMaster
		for _, pv := range pivots {
			if turnID > pv.AfterTurn {
				holder = pv.To
			}
		}
		return holder
	}

	turns, err := d.store.ListTurnsSinceID(ctx, sinceTurnID, 200)
	if err != nil {
		return nil, err
	}
	var out []HistoryTurn
	prevMaster := ""
	for _, t := range turns {
		if t.AgentID != masterAtTurn(t.ID) {
			continue
		}
		items, _ := d.store.GetTranscriptItems(ctx, t.ID)
		ht := HistoryTurn{Turn: t, Items: items}
		if prevMaster != "" && prevMaster != t.AgentID {
			ht.PivotFrom = prevMaster
		}
		prevMaster = t.AgentID
		out = append(out, ht)
	}
	return out, nil
}
