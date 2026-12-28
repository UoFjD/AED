// Command mockacp is a deterministic stdio ACP agent for testing AED without an LLM.
// Flags:
//
//	-acp-mcp          advertise mcpCapabilities.acp=true (otherwise uses stdio mcpServers)
//	-scenario=<name>  scripted behavior: echo | worker_obl | master_inspect | perm_test | block_once
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
)

type rpcMsg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   any             `json:"error,omitempty"`
}

var (
	flagACPMCP      = flag.Bool("acp-mcp", false, "advertise mcpCapabilities.acp=true")
	flagScenario    = flag.String("scenario", "echo", "behavior scenario")
	flagCrashFile   = flag.String("crash-marker", "", "if non-empty and missing, create it and exit(1) on first prompt")
	flagBlockMarker = flag.String("block-marker", "", "scenario block_once creates this marker and holds the first prompt until terminated")
)

type mockAgent struct {
	outMu       sync.Mutex
	out         io.Writer
	nextID      atomic.Int64
	pendingMu   sync.Mutex
	pending     map[string]chan rpcMsg
	cwd         string
	sessionID   string
	mcpServerID string
	mcpCmd      *exec.Cmd
	mcpStdin    io.WriteCloser
	mcpScanner  *bufio.Scanner
	mcpMu       sync.Mutex
}

func (m *mockAgent) send(v any) {
	b, _ := json.Marshal(v)
	m.outMu.Lock()
	defer m.outMu.Unlock()
	_, _ = m.out.Write(append(b, '\n'))
}

func (m *mockAgent) callHost(method string, params any) (rpcMsg, error) {
	id := fmt.Sprintf("ag_%d", m.nextID.Add(1))
	idRaw, _ := json.Marshal(id)
	ch := make(chan rpcMsg, 1)
	m.pendingMu.Lock()
	m.pending[id] = ch
	m.pendingMu.Unlock()

	pRaw, _ := json.Marshal(params)
	m.send(rpcMsg{JSONRPC: "2.0", ID: idRaw, Method: method, Params: pRaw})
	resp := <-ch
	return resp, nil
}

func (m *mockAgent) callMCPTool(name string, args any) (string, bool, error) {
	if *flagACPMCP {
		// Real MCP-over-ACP RFD wire format: flat params + {"result": ...} carrier
		resp, err := m.callHost("mcp/message", map[string]any{
			"serverId":  m.mcpServerID,
			"requestId": fmt.Sprintf("mcp-req:%d", m.nextID.Add(1)),
			"method":    "tools/call",
			"params": map[string]any{
				"name":      name,
				"arguments": args,
			},
		})
		if err != nil {
			return "", true, err
		}
		var carrier struct {
			Result struct {
				IsError bool `json:"isError"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(resp.Result, &carrier); err != nil {
			return string(resp.Result), true, nil
		}
		if len(carrier.Result.Content) > 0 {
			return carrier.Result.Content[0].Text, carrier.Result.IsError, nil
		}
		return string(resp.Result), carrier.Result.IsError, nil
	}

	reqPayload := map[string]any{
		"jsonrpc": "2.0",
		"id":      m.nextID.Add(1),
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	}
	if m.mcpStdin == nil {
		return "", true, fmt.Errorf("no stdio mcp server launched")
	}
	m.mcpMu.Lock()
	b, _ := json.Marshal(reqPayload)
	_, err := m.mcpStdin.Write(append(b, '\n'))
	if err != nil {
		m.mcpMu.Unlock()
		return "", true, err
	}
	if !m.mcpScanner.Scan() {
		m.mcpMu.Unlock()
		return "", true, fmt.Errorf("mcp stdio closed")
	}
	rawResp := append([]byte(nil), m.mcpScanner.Bytes()...)
	m.mcpMu.Unlock()

	var parsed struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return string(rawResp), true, nil
	}
	if len(parsed.Result.Content) > 0 {
		return parsed.Result.Content[0].Text, parsed.Result.IsError, nil
	}
	return string(rawResp), parsed.Result.IsError, nil
}

func (m *mockAgent) startStdioMCP(servers []struct {
	Type     string   `json:"type"`
	Name     string   `json:"name"`
	ServerID string   `json:"serverId"`
	Command  string   `json:"command"`
	Args     []string `json:"args"`
	Env      []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"env"`
}) {
	for _, srv := range servers {
		if srv.Name != "aed" {
			continue
		}
		if srv.Type == "acp" {
			m.mcpServerID = srv.ServerID
			// Exercise real RFD server/discover handshake immediately
			go func(sid string) {
				_, _ = m.callHost("mcp/message", map[string]any{
					"serverId":  sid,
					"requestId": "mcp-discover:0",
					"method":    "server/discover",
					"params": map[string]any{
						"_meta": map[string]any{"io.modelcontextprotocol/protocolVersion": "2026-07-28"},
					},
				})
			}(srv.ServerID)
			return
		}
		if srv.Command != "" {
			cmd := exec.Command(srv.Command, srv.Args...)
			if len(srv.Env) > 0 {
				env := append([]string(nil), os.Environ()...)
				for _, e := range srv.Env {
					env = append(env, e.Name+"="+e.Value)
				}
				cmd.Env = env
			}
			in, err := cmd.StdinPipe()
			if err != nil {
				return
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				return
			}
			if err := cmd.Start(); err != nil {
				return
			}
			m.mcpCmd = cmd
			m.mcpStdin = in
			sc := bufio.NewScanner(out)
			sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
			m.mcpScanner = sc
			// Send MCP initialize
			initReq := `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"mockacp","version":"0.1"}}}`
			_, _ = m.mcpStdin.Write([]byte(initReq + "\n"))
			_ = m.mcpScanner.Scan()
		}
	}
}

func (m *mockAgent) emitUpdate(update map[string]any) {
	p, _ := json.Marshal(map[string]any{
		"sessionId": m.sessionID,
		"update":    update,
	})
	m.send(rpcMsg{JSONRPC: "2.0", Method: "session/update", Params: p})
}

func (m *mockAgent) handlePrompt(prompt string) string {
	if *flagCrashFile != "" {
		if _, err := os.Stat(*flagCrashFile); os.IsNotExist(err) {
			_ = os.WriteFile(*flagCrashFile, []byte("crashed"), 0o600)
			os.Exit(1)
		}
	}

	switch *flagScenario {
	case "worker_obl":
		// Extract obligation ID from frame
		re := regexp.MustCompile(`obl_[a-zA-Z0-9]+`)
		oblID := re.FindString(prompt)
		if oblID == "" {
			m.emitUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "no obligation found"}})
			return "end_turn"
		}
		_, _, _ = m.callMCPTool("aed_obligation", map[string]any{"action": "claim", "id": oblID})

		// Write file in worktree
		outFile := filepath.Join(m.cwd, "work_output.txt")
		_ = os.WriteFile(outFile, []byte("implemented by worker\n"), 0o644)
		m.emitUpdate(map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "tc_1",
			"title":         "write work_output.txt",
			"kind":          "edit",
			"status":        "completed",
			"locations":     []map[string]any{{"path": "work_output.txt"}},
			"content":       []map[string]any{{"type": "text", "text": "WORKER_SECRET_DIAGNOSTIC_42"}},
		})

		// Attempt resolve BEFORE git commit -> must be rejected with [EDIRTY_WORKTREE]
		dirtyResp, isErr, _ := m.callMCPTool("aed_obligation", map[string]any{
			"action": "resolve", "id": oblID, "result": map[string]any{"note": "dirty attempt"},
		})
		m.emitUpdate(map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "tc_dirty",
			"title":         "dirty_resolve_check",
			"status":        "completed",
			"content":       []map[string]any{{"type": "text", "text": fmt.Sprintf("dirty_err=%v resp=%s", isErr, dirtyResp)}},
		})

		// Now git add & commit cleanly and resolve!
		for _, args := range [][]string{{"add", "work_output.txt"}, {"commit", "-m", "worker commit"}} {
			cmd := exec.Command("git", args...)
			cmd.Dir = m.cwd
			_ = cmd.Run()
		}
		_, _, _ = m.callMCPTool("aed_obligation", map[string]any{
			"action": "resolve", "id": oblID, "result": map[string]any{"done": true, "dirty_rejected": isErr && strings.Contains(dirtyResp, "EDIRTY_WORKTREE")},
		})
		m.emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "resolved " + oblID},
		})
		return "end_turn"

	case "master_inspect":
		// If this is the first turn, open obligation for lsu and await it
		if !strings.Contains(prompt, "sys/obligation/") && !strings.Contains(prompt, "resolved") {
			txt, _, _ := m.callMCPTool("aed_obligation", map[string]any{
				"action":            "open",
				"assignee":          "lsu",
				"title":             "Build work_output.txt",
				"spec":              map[string]any{"file": "work_output.txt"},
				"require_clean_git": true,
			})
			var parsed struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal([]byte(txt), &parsed)
			if parsed.ID != "" {
				_, _, _ = m.callMCPTool("aed_await", map[string]any{
					"obligations": []string{parsed.ID},
					"timeout_sec": 30,
				})
			}
			m.emitUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "dispatched " + parsed.ID},
			})
			return "end_turn"
		}
		// Second turn: inspect lsu transcript for WORKER_SECRET_DIAGNOSTIC_42 and emit bus/master/verified
		inspTxt, _, _ := m.callMCPTool("aed_inspect", map[string]any{
			"uri":   "aed://transcript/lsu",
			"query": "WORKER_SECRET_DIAGNOSTIC_42",
		})
		found := strings.Contains(inspTxt, "WORKER_SECRET_DIAGNOSTIC_42")
		_, _, _ = m.callMCPTool("aed_emit", map[string]any{
			"topic":   "bus/master/verified",
			"payload": map[string]any{"transcript_found": found},
		})
		m.emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": fmt.Sprintf("verified=%v", found)},
		})
		return "end_turn"

	case "history_gate":
		if !strings.Contains(prompt, "bus/bg/hold") {
			m.emitUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "echo:ok"}})
			return "end_turn"
		}
		m.callHost("session/request_permission", map[string]any{"sessionId": m.sessionID, "toolCall": map[string]any{"toolCallId": "hold", "kind": "edit"}, "options": []map[string]any{{"optionId": "reject_once", "kind": "reject_once", "name": "Reject"}}})
		m.emitUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "late-body"}})
		return "end_turn"
	case "block_once":
		blocked := false
		if *flagBlockMarker != "" {
			f, err := os.OpenFile(*flagBlockMarker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err == nil {
				_ = f.Close()
				blocked = true
			}
		}
		if blocked {
			// Keep the turn running until the host terminates this mock process.
			select {}
		}
		m.emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "blocked-once:ok"},
		})
		return "end_turn"

	case "perm_test", "parallel_permissions":
		request := func(id, path string) rpcMsg {
			resp, _ := m.callHost("session/request_permission", map[string]any{
				"sessionId": m.sessionID, "toolCall": map[string]any{"toolCallId": id, "title": "edit " + id, "kind": "edit", "locations": []map[string]any{{"path": path}}},
				"options": []map[string]any{
					{"optionId": "always", "kind": "allow_always", "name": "Always"},
					{"optionId": "allow_once", "kind": "allow_once", "name": "Allow"},
					{"optionId": "other", "kind": "allow_once", "name": "Other"},
					{"optionId": "reject_once", "kind": "reject_once", "name": "Reject"},
				},
			})
			return resp
		}
		var inResp, outResp rpcMsg
		inside := func() rpcMsg { return request("p_in", filepath.Join(m.cwd, "inside.txt")) }
		outside := func() rpcMsg { return request("p_out", filepath.Join(filepath.Dir(m.cwd), "escape.txt")) }
		if *flagScenario == "parallel_permissions" {
			ch := make(chan rpcMsg, 1)
			go func() { ch <- inside() }()
			outResp = outside()
			inResp = <-ch
		} else {
			inResp = inside()
			outResp = outside()
		}
		m.emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": fmt.Sprintf("in=%s out=%s", string(inResp.Result), string(outResp.Result))},
		})
		return "end_turn"

	default:
		// Echo mode: report whether recovery-notice was seen
		tag := "echo:"
		if strings.Contains(prompt, "<recovery-notice") {
			tag = "recovered:"
		}
		m.emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": tag + "ok"},
		})
		return "end_turn"
	}
}

func main() {
	flag.Parse()
	m := &mockAgent{
		out:     os.Stdout,
		pending: make(map[string]chan rpcMsg),
	}
	defer func() {
		if m.mcpCmd != nil && m.mcpCmd.Process != nil {
			_ = m.mcpCmd.Process.Kill()
		}
	}()

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg rpcMsg
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}
		// Is this a response to one of our outgoing calls?
		if msg.Method == "" && len(msg.ID) > 0 {
			var idStr string
			_ = json.Unmarshal(msg.ID, &idStr)
			m.pendingMu.Lock()
			ch := m.pending[idStr]
			delete(m.pending, idStr)
			m.pendingMu.Unlock()
			if ch != nil {
				ch <- msg
			}
			continue
		}

		// Handle incoming request concurrently so host calls (permission/mcp) don't deadlock stdin loop
		go func(req rpcMsg) {
			switch req.Method {
			case "initialize":
				res, _ := json.Marshal(map[string]any{
					"protocolVersion": 1,
					"agentCapabilities": map[string]any{
						"loadSession": false,
						"mcpCapabilities": map[string]any{
							"acp": *flagACPMCP,
						},
					},
					"agentInfo": map[string]any{"name": "mockacp", "version": "0.1.0"},
				})
				m.send(rpcMsg{JSONRPC: "2.0", ID: req.ID, Result: res})

			case "session/new":
				var p struct {
					Cwd        string `json:"cwd"`
					MCPServers []struct {
						Type     string   `json:"type"`
						Name     string   `json:"name"`
						ServerID string   `json:"serverId"`
						Command  string   `json:"command"`
						Args     []string `json:"args"`
						Env      []struct {
							Name  string `json:"name"`
							Value string `json:"value"`
						} `json:"env"`
					} `json:"mcpServers"`
				}
				_ = json.Unmarshal(req.Params, &p)
				m.cwd = p.Cwd
				m.sessionID = "sess_mock_1"
				m.startStdioMCP(p.MCPServers)
				res, _ := json.Marshal(map[string]any{"sessionId": m.sessionID})
				m.send(rpcMsg{JSONRPC: "2.0", ID: req.ID, Result: res})

			case "session/set_model", "session/set_config_option":
				fmt.Fprintln(os.Stderr, "API_KEY=hidden-value")
				fmt.Fprintln(os.Stderr, "unsupported selection")
				m.send(rpcMsg{JSONRPC: "2.0", ID: req.ID, Error: map[string]any{"code": -32601, "message": "not supported"}})
			case "session/load", "session/resume":
				// Simulate unsupported load to exercise fallback to session/new + <recovery-notice>
				m.send(rpcMsg{JSONRPC: "2.0", ID: req.ID, Error: map[string]any{"code": -32601, "message": "not supported"}})

			case "session/prompt":
				var p struct {
					Prompt []struct {
						Text string `json:"text"`
					} `json:"prompt"`
				}
				_ = json.Unmarshal(req.Params, &p)
				var full strings.Builder
				for _, blk := range p.Prompt {
					full.WriteString(blk.Text)
				}
				stopReason := m.handlePrompt(full.String())
				res, _ := json.Marshal(map[string]any{
					"stopReason": stopReason,
					"usage":      map[string]int{"inputTokens": 100, "outputTokens": 25},
				})
				m.send(rpcMsg{JSONRPC: "2.0", ID: req.ID, Result: res})

			case "session/cancel":
				// Notification
			}
		}(msg)
	}
}
