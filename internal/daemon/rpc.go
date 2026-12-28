package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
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

// Reload only explicit up requests. Other components retain their immutable
// startup config; dispatch reads the effective limits from the store.
func (d *Daemon) rpcReload(ctx context.Context, requestedPath string) (*ReloadResult, error) {
	d.reloadMu.Lock()
	defer d.reloadMu.Unlock()
	if requestedPath != d.cfg.ConfigPath {
		return nil, fmt.Errorf("up requires the running instance's original config %q", d.cfg.ConfigPath)
	}
	next, err := config.Load(d.cfg.ConfigPath)
	if err != nil {
		return nil, err
	}

	var result ReloadResult
	deltas := make(map[string]int)
	limits := make(map[string]int, len(next.Agents))
	for id, ag := range next.Agents {
		old := d.cfg.Agents[id].MaxTurns
		if d.appliedStaticTurns != nil {
			old = d.appliedStaticTurns[id]
		}
		limits[id] = ag.MaxTurns
		if ag.MaxTurns != old {
			deltas[id] = ag.MaxTurns - old
			result.Changes = append(result.Changes, ReloadChange{AgentID: id, OldMaxTurns: old, NewMaxTurns: ag.MaxTurns})
		}
		// Normalize the private copy for an all-or-nothing comparison.
		ag.MaxTurns = d.cfg.Agents[id].MaxTurns
		next.Agents[id] = ag
	}
	if !reflect.DeepEqual(next, d.cfg) {
		return nil, fmt.Errorf("configuration changed outside static max_turns; restart required")
	}
	if len(deltas) > 0 {
		if err := d.store.AdjustStaticTurnLimits(ctx, deltas); err != nil {
			return nil, err
		}
		d.appliedStaticTurns = limits
		d.rec.TriggerReconcile()
		sort.Slice(result.Changes, func(i, j int) bool { return result.Changes[i].AgentID < result.Changes[j].AgentID })
	}
	return &result, nil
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
			l, err := d.store.ForceSetMaster(ctx, p.AgentID)
			if err != nil {
				_ = writeLine(rpcResp{OK: false, Error: err.Error()})
				continue
			}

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
				Summary     bool  `json:"summary"`
				Cursor      bool  `json:"cursor"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Cursor {
				latest, e := d.store.LatestTurnID(ctx)
				if e != nil {
					_ = writeLine(rpcResp{Error: e.Error()})
				} else {
					_ = writeLine(rpcResp{OK: true, Result: latest})
				}
				continue
			}
			hist, err := d.buildMasterHistory(ctx, p.SinceTurnID, p.Summary)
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
			watchCtx, cancel := streamContext()
			defer cancel()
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
				case <-watchCtx.Done():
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

func (d *Daemon) buildMasterHistory(ctx context.Context, since int64, summary bool) ([]HistoryTurn, error) {
	// Bound this read before fetching pivots. Later pivots cannot affect these IDs.
	end, err := d.store.LatestTurnID(ctx)
	if err != nil || since >= end {
		return nil, err
	}
	var pivots []masterPivotRecord
	if raw, e := d.store.GetMeta(ctx, "master_pivots"); e == nil {
		if err = json.Unmarshal([]byte(raw), &pivots); err != nil {
			return nil, err
		}
	} else if e != store.ErrNotFound {
		return nil, e
	}
	holder := d.cfg.Instance.InitialMaster
	for len(pivots) > 0 && since > pivots[0].AfterTurn {
		holder = pivots[0].To
		pivots = pivots[1:]
	}
	prevMaster := ""
	if since > 0 {
		prevMaster = holder
	}
	var out []HistoryTurn
	for since < end {
		turns, e := d.store.ListTurnsSinceID(ctx, since, 200)
		if e != nil {
			return nil, e
		}
		if len(turns) == 0 {
			break
		}
		for _, t := range turns {
			if t.ID > end {
				return out, nil
			}
			since = t.ID
			for len(pivots) > 0 && t.ID > pivots[0].AfterTurn {
				holder = pivots[0].To
				pivots = pivots[1:]
			}
			if t.AgentID != holder {
				continue
			}
			ht := HistoryTurn{Turn: t}
			if !summary {
				ht.Items, err = d.store.GetTranscriptItems(ctx, t.ID)
				if err != nil {
					return nil, err
				}
			}
			if prevMaster != "" && prevMaster != holder {
				ht.PivotFrom = prevMaster
			}
			prevMaster = holder
			out = append(out, ht)
			if len(out) == 200 {
				return out, nil
			}
		}
	}
	return out, nil
}
