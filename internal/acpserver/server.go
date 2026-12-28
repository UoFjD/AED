package acpserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/harness"
)

const logicalSessionID = "aed-master"

type rpcMsg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErr         `json:"error,omitempty"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type Server struct {
	client *daemon.Client
	r      io.Reader
	w      io.Writer

	writeMu sync.Mutex

	mu             sync.Mutex
	lastSeenTurnID int64
	// IDs already shown beyond an unfinished master turn, including live replies.
	seenAhead     map[int64]bool
	inFlightCount int
	pendingPerms  map[string]harness.PermissionRequest
	promptWG      sync.WaitGroup
}

func New(client *daemon.Client, r io.Reader, w io.Writer) *Server {
	return &Server{
		client:       client,
		r:            r,
		w:            w,
		seenAhead:    make(map[int64]bool),
		pendingPerms: make(map[string]harness.PermissionRequest),
	}
}

func (s *Server) send(v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.w.Write(buf.Bytes())
	return err
}

func (s *Server) emitTextChunk(kind, text string) {
	if text == "" {
		return
	}
	_ = s.send(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": logicalSessionID,
			"update": map[string]any{
				"sessionUpdate": kind,
				"content": map[string]any{
					"type": "text",
					"text": text,
				},
			},
		},
	})
}

func (s *Server) Serve(ctx context.Context) error {
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Start permission watcher in background; ONLY forward to client when a prompt is in flight
	// (strictly preventing unsolicited RPC traffic when idle, per PRD §7.2).
	if permCh, err := s.client.ACPWatchPermissions(serveCtx); err == nil {
		go s.watchPermissions(serveCtx, permCh)
	}

	sc := bufio.NewScanner(s.r)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg rpcMsg
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}

		// Handle IDE response to our session/request_permission call
		if msg.Method == "" && len(msg.ID) > 0 {
			s.handlePermissionReply(serveCtx, msg)
			continue
		}

		switch msg.Method {
		case "initialize":
			_ = s.send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentCapabilities": map[string]any{
						"loadSession": true,
					},
					"agentInfo": map[string]any{
						"name":    "aed",
						"version": "0.1.0",
					},
				},
			})

		case "session/new", "session/load":
			// Attach skips settled history. Load replays the current snapshot,
			// including text already recorded for a still-running turn.
			attach := msg.Method == "session/new"
			var since int64
			var hist []daemon.HistoryTurn
			var err error
			if attach {
				since, err = s.client.ACPCursor()
			}
			if err == nil {
				hist, err = s.client.ACPHistory(serveCtx, since, attach)
			}
			if err != nil {
				_ = s.send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": &rpcErr{Code: -32000, Message: err.Error()}})
				continue
			}
			if !attach {
				for _, ht := range hist {
					if ht.PivotFrom != "" {
						s.emitTextChunk("agent_message_chunk", fmt.Sprintf("\n--- Master pivot: %s -> %s ---\n", ht.PivotFrom, ht.Turn.AgentID))
					}
					for _, it := range ht.Items {
						switch it.Kind {
						case "user_text":
							s.emitTextChunk("user_message_chunk", it.ContentText)
						case "agent_text":
							s.emitTextChunk("agent_message_chunk", it.ContentText)
						}
					}
				}
			}
			s.mu.Lock()
			s.lastSeenTurnID = since
			clear(s.seenAhead)
			s.consumeHistory(hist, false)
			s.mu.Unlock()
			_ = s.send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"sessionId": logicalSessionID,
				},
			})

		case "session/prompt":
			var p struct {
				Prompt []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"prompt"`
			}
			if err := json.Unmarshal(msg.Params, &p); err != nil {
				_ = s.send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   &rpcErr{Code: -32602, Message: "invalid params: " + err.Error()},
				})
				continue
			}
			var parts []string
			invalidErr := ""
			if len(p.Prompt) == 0 {
				invalidErr = "invalid params: prompt must contain at least one text block"
			}
			for _, blk := range p.Prompt {
				if blk.Type != "text" {
					invalidErr = fmt.Sprintf("invalid params: unsupported prompt block type %q", blk.Type)
					break
				}
				if strings.TrimSpace(blk.Text) == "" {
					invalidErr = "invalid params: empty text prompt block"
					break
				}
				parts = append(parts, blk.Text)
			}
			if invalidErr != "" {
				_ = s.send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   &rpcErr{Code: -32602, Message: invalidErr},
				})
				continue
			}
			promptText := strings.Join(parts, "\n")
			s.promptWG.Add(1)
			go s.handlePrompt(serveCtx, msg.ID, promptText)

		case "session/cancel":
			// Scoped cancellation: cancels ONLY Master's current turn, leaving background workers untouched
			_ = s.client.ACPCancel(serveCtx)

		default:
			if len(msg.ID) > 0 {
				_ = s.send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   &rpcErr{Code: -32601, Message: "method not supported: " + msg.Method},
				})
			}
		}
	}

	// Stdin EOF shuts down the frontend: cancel in-flight prompt RPCs before
	// waiting so queued prompts cannot block shutdown indefinitely.
	cancel()
	s.promptWG.Wait()
	s.mu.Lock()
	clear(s.pendingPerms)
	s.mu.Unlock()
	return sc.Err()
}

// consumeHistory runs under mu. Advance only through a settled prefix of
// the master timeline. Worker IDs do not participate. A delivered ID can
// be forgotten as soon as the prefix catches up to it.
func (s *Server) consumeHistory(hist []daemon.HistoryTurn, notify bool) string {
	label := "Background turns completed"
	var summaries []string
	gap := false
	for _, ht := range hist {
		tr := ht.Turn
		if tr.ID <= s.lastSeenTurnID {
			continue
		}
		if tr.Status == "pending" || tr.Status == "running" {
			gap = true
			continue
		}
		if notify && !s.seenAhead[tr.ID] {
			if ht.PivotFrom != "" {
				summaries = append(summaries, fmt.Sprintf("pivot %s->%s", ht.PivotFrom, tr.AgentID))
			}
			reason := tr.StopReason
			if tr.Status != "completed" || reason == "cancelled" || reason == "error" || reason == "failed" {
				label = "Background turns"
			}
			if reason == "" || tr.Status != "completed" {
				reason = tr.Status
			}
			summaries = append(summaries, fmt.Sprintf("turn#%d(%s:%s)", tr.ID, tr.AgentID, reason))
		}
		if gap {
			s.seenAhead[tr.ID] = true
		} else {
			delete(s.seenAhead, tr.ID)
			s.lastSeenTurnID = tr.ID
		}
	}
	if len(summaries) == 0 {
		return ""
	}
	return fmt.Sprintf("[%s: %s]\n", label, strings.Join(summaries, ", "))
}

func (s *Server) handlePrompt(ctx context.Context, reqID json.RawMessage, text string) {
	defer s.promptWG.Done()

	s.mu.Lock()
	s.inFlightCount++
	lastSeen := s.lastSeenTurnID
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if s.inFlightCount > 0 {
			s.inFlightCount--
		}
		s.mu.Unlock()
	}()

	// A queued prompt may start long after the request arrived. Read the
	// prefix at the first stream frame, before forwarding any live text.
	// Even a fast adapter may have completed by the time we see its frame.
	synced := false
	syncPrefix := func(id int64) {
		if synced {
			return
		}
		synced = true
		hist, err := s.client.ACPHistory(ctx, lastSeen, true)
		s.mu.Lock()
		if id > s.lastSeenTurnID {
			s.seenAhead[id] = true
		}
		var text string
		if err == nil {
			text = s.consumeHistory(hist, true)
		}
		s.mu.Unlock()
		if text != "" {
			s.emitTextChunk("agent_message_chunk", text)
		}
	}
	out, err := s.client.ACPPrompt(ctx, text, func(id int64, raw json.RawMessage) {
		syncPrefix(id)
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return
		}
		m["sessionId"] = logicalSessionID
		_ = s.send(map[string]any{
			"jsonrpc": "2.0",
			"method":  "session/update",
			"params":  m,
		})
	})
	if ctx.Err() != nil {
		return
	}
	if out != nil {
		syncPrefix(out.TurnID)
	}
	if err != nil {
		_ = s.send(map[string]any{
			"jsonrpc": "2.0",
			"id":      reqID,
			"error":   &rpcErr{Code: -32000, Message: err.Error()},
		})
		return
	}

	stopReason := "end_turn"
	if out != nil && out.StopReason != "" {
		stopReason = out.StopReason
	}
	_ = s.send(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"result": map[string]any{
			"stopReason": stopReason,
		},
	})
}

func (s *Server) watchPermissions(ctx context.Context, ch <-chan harness.PermissionRequest) {
	for {
		select {
		case pr, ok := <-ch:
			if !ok {
				return
			}
			// The daemon accepts a boolean decision. Offer exactly the one-shot
			// options the adapter will receive for that decision.
			options := make([]harness.PermissionOption, 0, 2)
			for _, allow := range []bool{true, false} {
				if opt := harness.PickOption(pr.Options, allow); opt.OptionID != "" {
					options = append(options, opt)
				}
			}
			pr.Options = options
			s.mu.Lock()
			active := s.inFlightCount > 0
			if active && len(options) > 0 {
				s.pendingPerms[pr.ReqID] = pr
			}
			s.mu.Unlock()
			if !active {
				continue
			}
			if len(options) == 0 {
				_ = s.client.Approve(ctx, pr.ReqID, false, "no one-shot options")
				continue
			}

			_ = s.send(map[string]any{
				"jsonrpc": "2.0",
				"id":      pr.ReqID,
				"method":  "session/request_permission",
				"params": map[string]any{
					"sessionId": logicalSessionID,
					"toolCall":  pr.ToolCall,
					"options":   pr.Options,
				},
			})
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) handlePermissionReply(ctx context.Context, msg rpcMsg) {
	var idStr string
	if err := json.Unmarshal(msg.ID, &idStr); err != nil {
		return
	}
	s.mu.Lock()
	pr, ok := s.pendingPerms[idStr]
	delete(s.pendingPerms, idStr)
	s.mu.Unlock()
	if !ok {
		return
	}
	var res struct {
		Outcome struct {
			Outcome  string `json:"outcome"`
			OptionID string `json:"optionId"`
		} `json:"outcome"`
	}
	allow := json.Unmarshal(msg.Result, &res) == nil && res.Outcome.Outcome == "selected" && res.Outcome.OptionID != "" && res.Outcome.OptionID == harness.PickOptionID(pr.Options, true)
	_ = s.client.Approve(ctx, pr.ReqID, allow, "acp")
}
