package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aed-runtime/aed/internal/store"
)

type hubEvent = store.Event

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErrObj      `json:"error,omitempty"`
}

type rpcErrObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type acpRPCError struct {
	method  string
	code    int
	message string
}

func (e *acpRPCError) Error() string {
	return fmt.Sprintf("acp %s error (%d): %s", e.method, e.code, e.message)
}

const (
	rpcMethodNotFound   = -32601
	rpcResourceNotFound = -32002
	rpcInternalError    = -32603
)

var explicitSessionNotFound = regexp.MustCompile(`(?i)\b(?:unknown session|no such session|session(?:\s+id)?\s+(?:not found|does not exist|doesn't exist)|session\s+[a-z0-9_.:-]*\d[a-z0-9_.:-]*\s+(?:not found|does not exist|doesn't exist))\b`)

func isUnsupportedRPCMethod(err error) bool {
	var re *acpRPCError
	return errors.As(err, &re) && re.code == rpcMethodNotFound
}

// isSessionAbsent is deliberately narrow: a dedicated ResourceNotFound code, or
// an explicit "session ... not found/does not exist" message. Auth, internal
// errors and transport failures stay retryable and never discard the ID.
func isSessionAbsent(err error) bool {
	var re *acpRPCError
	if !errors.As(err, &re) {
		return false
	}
	if re.code == rpcResourceNotFound {
		return true
	}
	if re.code == rpcMethodNotFound || re.code == rpcInternalError || re.code == -32001 {
		return false
	}
	return explicitSessionNotFound.MatchString(strings.TrimSpace(re.message))
}

type acpCapabilities struct {
	LoadSession bool
	MCPACP      bool
	ForkSession bool
	Resume      bool
}

type acpClient struct {
	agentID string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdout  io.ReadCloser

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan rpcEnvelope

	updateMu sync.RWMutex
	onUpdate func(json.RawMessage)

	onServerReq func(ctx context.Context, method string, params json.RawMessage) (any, *rpcErrObj)
	done        chan error
	closed      atomic.Bool
}

func startACPClient(
	ctx context.Context,
	agentID, workDir, command string,
	args []string,
	stderr io.Writer,
	onServerReq func(ctx context.Context, method string, params json.RawMessage) (any, *rpcErrObj),
) (*acpClient, error) {
	cmd := exec.Command(command, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if workDir != "" {
		cmd.Dir = workDir
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	cmd.Stderr = stderr
	cmd.WaitDelay = 500 * time.Millisecond
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", command, err)
	}

	c := &acpClient{
		agentID:     agentID,
		cmd:         cmd,
		stdin:       stdin,
		stdout:      stdout,
		pending:     make(map[string]chan rpcEnvelope),
		onServerReq: onServerReq,
		done:        make(chan error, 1),
	}

	go c.readLoop()
	return c, nil
}

func (c *acpClient) readLoop() {
	sc := bufio.NewScanner(c.stdout)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg rpcEnvelope
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}
		if msg.Method == "" && len(msg.ID) > 0 {
			key := normalizeID(msg.ID)
			c.pendingMu.Lock()
			ch := c.pending[key]
			delete(c.pending, key)
			c.pendingMu.Unlock()
			if ch != nil {
				ch <- msg
			}
			continue
		}
		if msg.Method == "session/update" {
			c.updateMu.RLock()
			fn := c.onUpdate
			c.updateMu.RUnlock()
			if fn != nil {
				fn(msg.Params)
			}
			continue
		}
		if len(msg.ID) > 0 && msg.Method != "" {
			go func(req rpcEnvelope) {
				var res any
				var rerr *rpcErrObj
				if c.onServerReq != nil {
					res, rerr = c.onServerReq(context.Background(), req.Method, req.Params)
				} else {
					rerr = &rpcErrObj{Code: -32601, Message: "method not handled"}
				}
				resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
				if rerr != nil {
					resp["error"] = rerr
				} else {
					resp["result"] = res
				}
				_ = c.writeJSON(resp)
			}(msg)
		}
	}

	waitErr := c.cmd.Wait()
	c.pendingMu.Lock()
	for k, ch := range c.pending {
		ch <- rpcEnvelope{Error: &rpcErrObj{Code: -32000, Message: "acp process exited"}}
		delete(c.pending, k)
	}
	c.pendingMu.Unlock()
	c.done <- waitErr
	close(c.done)
}

func normalizeID(raw json.RawMessage) string {
	return string(bytes.TrimSpace(raw))
}

func (c *acpClient) writeJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.stdin.Write(append(b, '\n'))
	return err
}

func (c *acpClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	idNum := c.nextID.Add(1)
	idRaw, _ := json.Marshal(idNum)
	key := normalizeID(idRaw)
	ch := make(chan rpcEnvelope, 1)

	c.pendingMu.Lock()
	c.pending[key] = ch
	c.pendingMu.Unlock()

	pRaw, _ := json.Marshal(params)
	if err := c.writeJSON(rpcEnvelope{JSONRPC: "2.0", ID: idRaw, Method: method, Params: pRaw}); err != nil {
		c.pendingMu.Lock()
		delete(c.pending, key)
		c.pendingMu.Unlock()
		return nil, err
	}

	select {
	case resp := <-ch:
		if resp.Error != nil {
			return nil, &acpRPCError{method: method, code: resp.Error.Code, message: resp.Error.Message}
		}
		return resp.Result, nil
	case <-ctx.Done():
		c.pendingMu.Lock()
		delete(c.pending, key)
		c.pendingMu.Unlock()
		return nil, ctx.Err()
	}
}

func (c *acpClient) notify(method string, params any) error {
	pRaw, _ := json.Marshal(params)
	return c.writeJSON(rpcEnvelope{JSONRPC: "2.0", Method: method, Params: pRaw})
}

func (c *acpClient) setUpdateHandler(fn func(json.RawMessage)) {
	c.updateMu.Lock()
	c.onUpdate = fn
	c.updateMu.Unlock()
}

func (c *acpClient) initialize(ctx context.Context) (acpCapabilities, error) {
	// PRD §7.1: clientCapabilities MUST be {} so each CLI uses its native fs/terminal in its own worktree/host.
	res, err := c.call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo":         map[string]any{"name": "aed", "version": "0.1.0"},
	})
	if err != nil {
		return acpCapabilities{}, err
	}
	var parsed struct {
		AgentCapabilities struct {
			LoadSession     bool `json:"loadSession"`
			MCPCapabilities struct {
				ACP bool `json:"acp"`
			} `json:"mcpCapabilities"`
			SessionCapabilities struct {
				Fork   any `json:"fork"`
				Resume any `json:"resume"`
			} `json:"sessionCapabilities"`
		} `json:"agentCapabilities"`
	}
	_ = json.Unmarshal(res, &parsed)
	return acpCapabilities{
		LoadSession: parsed.AgentCapabilities.LoadSession,
		MCPACP:      parsed.AgentCapabilities.MCPCapabilities.ACP,
		ForkSession: parsed.AgentCapabilities.SessionCapabilities.Fork != nil,
		Resume:      parsed.AgentCapabilities.SessionCapabilities.Resume != nil,
	}, nil
}

func (c *acpClient) close() {
	if c.closed.Swap(true) {
		return
	}
	_ = c.stdin.Close()
	select {
	case <-c.done:
	case <-time.After(500 * time.Millisecond):
		if c.cmd.Process != nil {
			// Kill the entire child process group so grandchildren (mcp-stdio, sub-shells) do not leak.
			_ = syscall.Kill(-c.cmd.Process.Pid, syscall.SIGKILL)
			_ = c.cmd.Process.Kill()
		}
		<-c.done
	}
}
