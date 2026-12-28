package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type Client struct {
	sockPath string
	mu       sync.Mutex
	conn     net.Conn
	sc       *bufio.Scanner
}

func Dial(sockPath string) (*Client, error) {
	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", sockPath, err)
	}
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	return &Client{sockPath: sockPath, conn: conn, sc: sc}, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) call(method string, params any, out any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var pRaw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		pRaw = b
	}
	line, err := json.Marshal(rpcReq{Method: method, Params: pRaw})
	if err != nil {
		return err
	}
	if _, err := c.conn.Write(append(line, '\n')); err != nil {
		return err
	}
	if !c.sc.Scan() {
		if err := c.sc.Err(); err != nil {
			return err
		}
		return fmt.Errorf("connection closed")
	}
	var resp struct {
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  string          `json:"error"`
	}
	if err := json.Unmarshal(c.sc.Bytes(), &resp); err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("%s", resp.Error)
	}
	if out != nil && len(resp.Result) > 0 {
		return json.Unmarshal(resp.Result, out)
	}
	return nil
}

func (c *Client) Status(ctx context.Context) (*StatusResult, error) {
	var res StatusResult
	if err := c.call("status", nil, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) StatusVerbose(ctx context.Context) (*StatusResult, error) {
	var res StatusResult
	if err := c.call("status", map[string]bool{"verbose": true}, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Down(ctx context.Context) error {
	return c.call("down", nil, nil)
}

func (c *Client) Reload(ctx context.Context, configPath string) (*ReloadResult, error) {
	var res ReloadResult
	if err := c.call("up.reload", map[string]string{"config_path": configPath}, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Pub(ctx context.Context, topic, payloadJSON string) (int64, int, error) {
	var res struct {
		Seq int64 `json:"seq"`
		TTL int   `json:"ttl"`
	}
	if err := c.call("pub", map[string]string{"topic": topic, "payload_json": payloadJSON}, &res); err != nil {
		return 0, 0, err
	}
	return res.Seq, res.TTL, nil
}

// SubEnd reports how a subscription stream terminated and the last cursor
// position safely observed by the caller.
type SubEnd struct {
	Cursor int64
	Err    error
}

// SubStream carries ordered matching events and a terminal status with cursor.
type SubStream struct {
	Events <-chan store.Event
	Done   <-chan SubEnd
}

// Sub opens a live-only streaming connection to run.sock and yields matching
// events until ctx is cancelled.
func (c *Client) Sub(ctx context.Context, filter string) (<-chan store.Event, error) {
	s, err := c.SubFrom(ctx, filter, nil)
	if err != nil {
		return nil, err
	}
	return s.Events, nil
}

// SubFrom opens a streaming connection to run.sock. When sinceSeq is nil the
// stream is live-only starting at the initial max seq; an explicit value
// (including 0) replays matching events with seq > *sinceSeq first.
func (c *Client) SubFrom(ctx context.Context, filter string, sinceSeq *int64) (*SubStream, error) {
	sc, err := Dial(c.sockPath)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"filter": filter}
	if sinceSeq != nil {
		params["since_seq"] = *sinceSeq
	}
	var ack struct {
		Subscribed string `json:"subscribed"`
		Cursor     int64  `json:"cursor"`
	}
	if err := sc.call("sub", params, &ack); err != nil {
		_ = sc.Close()
		return nil, err
	}
	events := make(chan store.Event)
	done := make(chan SubEnd, 1)
	stop := context.AfterFunc(ctx, func() { _ = sc.Close() })
	go func() {
		cursor := ack.Cursor
		var endErr error
		defer func() {
			_ = sc.Close()
			close(events)
			stop()
			done <- SubEnd{Cursor: cursor, Err: endErr}
		}()
		for sc.sc.Scan() {
			var frame struct {
				store.Event
				Error string `json:"error"`
			}
			if err := json.Unmarshal(sc.sc.Bytes(), &frame); err != nil {
				endErr = err
				return
			}
			if frame.Error != "" {
				endErr = fmt.Errorf("sub: %s", frame.Error)
				return
			}
			if frame.Seq <= cursor {
				endErr = fmt.Errorf("invalid subscription sequence %d after %d", frame.Seq, cursor)
				return
			}
			select {
			case events <- frame.Event:
				cursor = frame.Seq
			case <-ctx.Done():
				endErr = ctx.Err()
				return
			}
		}
		if ctx.Err() != nil {
			endErr = ctx.Err()
		} else if err := sc.sc.Err(); err != nil {
			endErr = err
		} else {
			endErr = io.EOF
		}
	}()
	return &SubStream{Events: events, Done: done}, nil
}

func (c *Client) MasterGet(ctx context.Context) (*store.Lease, error) {
	var l store.Lease
	if err := c.call("master.get", nil, &l); err != nil {
		return nil, err
	}
	return &l, nil
}

func (c *Client) MasterSet(ctx context.Context, agentID string) (*store.Lease, error) {
	var l store.Lease
	if err := c.call("master.set", map[string]string{"agent_id": agentID}, &l); err != nil {
		return nil, err
	}
	return &l, nil
}

func (c *Client) Approve(ctx context.Context, reqID string, allow bool, reason string) error {
	return c.call("approve", map[string]any{"req_id": reqID, "allow": allow, "reason": reason}, nil)
}

func (c *Client) Shock(ctx context.Context, agentID, message string) error {
	return c.call("shock", map[string]string{"agent_id": agentID, "message": message}, nil)
}

func (c *Client) Flatline(ctx context.Context) error {
	return c.call("flatline", nil, nil)
}

func (c *Client) Resume(ctx context.Context) error {
	return c.call("resume", nil, nil)
}

func (c *Client) MCPRPC(ctx context.Context, agentID, token string, raw json.RawMessage) (json.RawMessage, error) {
	var res json.RawMessage
	if err := c.call("mcp.rpc", map[string]any{"agent_id": agentID, "token": token, "raw": raw}, &res); err != nil {
		return nil, err
	}
	return res, nil
}

func (c *Client) ListInterruptedTurns(ctx context.Context) ([]store.Turn, error) {
	var turns []store.Turn
	if err := c.call("interrupted.list", nil, &turns); err != nil {
		return nil, err
	}
	return turns, nil
}

func (c *Client) AcknowledgeInterruptedTurn(ctx context.Context, turnID int64) (*store.Turn, error) {
	var turn store.Turn
	if err := c.call("interrupted.ack", map[string]int64{"turn_id": turnID}, &turn); err != nil {
		return nil, err
	}
	return &turn, nil
}

func (c *Client) ACPHistory(ctx context.Context, since int64, summary bool) ([]HistoryTurn, error) {
	var out []HistoryTurn
	for {
		var page []HistoryTurn
		if err := c.call("acp.history", map[string]any{"since_turn_id": since, "summary": summary}, &page); err != nil {
			return nil, err
		}
		out = append(out, page...)
		if len(page) < 200 {
			return out, nil
		}
		since = page[len(page)-1].Turn.ID
	}
}

func (c *Client) ACPCursor() (int64, error) {
	var id int64
	err := c.call("acp.history", map[string]bool{"cursor": true}, &id)
	return id, err
}

func (c *Client) ACPCancel(ctx context.Context) error {
	sc, err := Dial(c.sockPath)
	if err != nil {
		return err
	}
	defer sc.Close()
	return sc.call("acp.cancel", nil, nil)
}

// ACPPrompt opens a dedicated streaming connection to run.sock for a human prompt turn.
func (c *Client) ACPPrompt(ctx context.Context, text string, onUpdate func(int64, json.RawMessage)) (*reconcile.TurnOutput, error) {
	sc, err := Dial(c.sockPath)
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	stop := context.AfterFunc(ctx, func() { _ = sc.Close() })
	defer stop()

	pRaw, _ := json.Marshal(map[string]string{"text": text})
	line, _ := json.Marshal(rpcReq{Method: "acp.prompt", Params: pRaw})
	if _, err := sc.conn.Write(append(line, '\n')); err != nil {
		return nil, err
	}
	for sc.sc.Scan() {
		var frame struct {
			Type   string                `json:"type"`
			TurnID int64                 `json:"turn_id"`
			Data   json.RawMessage       `json:"data"`
			Output *reconcile.TurnOutput `json:"output"`
			Error  string                `json:"error"`
		}
		if err := json.Unmarshal(sc.sc.Bytes(), &frame); err != nil {
			continue
		}
		switch frame.Type {
		case "update":
			if onUpdate != nil {
				onUpdate(frame.TurnID, frame.Data)
			}
		case "done":
			return frame.Output, nil
		case "error":
			return frame.Output, fmt.Errorf("%s", frame.Error)
		}
	}
	if err := sc.sc.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("prompt stream ended unexpectedly")
}

func (c *Client) ACPWatchPermissions(ctx context.Context) (<-chan harness.PermissionRequest, error) {
	sc, err := Dial(c.sockPath)
	if err != nil {
		return nil, err
	}
	if err := sc.call("acp.permissions", nil, nil); err != nil {
		_ = sc.Close()
		return nil, err
	}
	ch := make(chan harness.PermissionRequest, 16)
	go func() {
		<-ctx.Done()
		_ = sc.Close()
	}()
	go func() {
		defer close(ch)
		defer sc.Close()
		for sc.sc.Scan() {
			var pr harness.PermissionRequest
			if err := json.Unmarshal(sc.sc.Bytes(), &pr); err == nil && pr.ReqID != "" {
				select {
				case ch <- pr:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch, nil
}
