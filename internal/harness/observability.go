package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type promptResult struct {
	StopReason   string
	InputTokens  int
	CachedTokens int
	OutputTokens int
}

// parsePromptResult extracts stopReason and token usage across ACP variants
// (standard cachedReadTokens, legacy cachedTokens, and snake_case fallbacks).
func parsePromptResult(raw json.RawMessage) promptResult {
	var parsed struct {
		StopReason string `json:"stopReason"`
		Usage      struct {
			InputTokens      int `json:"inputTokens"`
			InputTokensSnake int `json:"input_tokens"`
			CachedReadTokens int `json:"cachedReadTokens"`
			CachedTokens     int `json:"cachedTokens"`
			CacheReadTokens  int `json:"cacheReadTokens"`
			CacheReadSnake   int `json:"cache_read_tokens"`
			CachedSnake      int `json:"cached_tokens"`
			OutputTokens     int `json:"outputTokens"`
			OutputSnake      int `json:"output_tokens"`
		} `json:"usage"`
	}
	_ = json.Unmarshal(raw, &parsed)

	inTok := parsed.Usage.InputTokens
	if inTok == 0 {
		inTok = parsed.Usage.InputTokensSnake
	}
	outTok := parsed.Usage.OutputTokens
	if outTok == 0 {
		outTok = parsed.Usage.OutputSnake
	}
	cached := firstNonZero(
		parsed.Usage.CachedReadTokens,
		parsed.Usage.CachedTokens,
		parsed.Usage.CacheReadTokens,
		parsed.Usage.CacheReadSnake,
		parsed.Usage.CachedSnake,
	)
	return promptResult{
		StopReason:   parsed.StopReason,
		InputTokens:  inTok,
		CachedTokens: cached,
		OutputTokens: outTok,
	}
}

func firstNonZero(vals ...int) int {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

type toolCallState struct {
	id            string
	name          string
	title         string
	kind          string
	rawInput      any
	emittedCall   bool
	emittedResult bool
}

type turnRecorder struct {
	store        *store.Store
	turnID       int64
	agentID      string
	host         string
	worktreePath string

	onTranscriptError func(error)
	transcriptWarned  bool
	mu                sync.Mutex
	itemSeq           atomic.Int32
	textBuf           strings.Builder
	thoughtBuf        strings.Builder
	tools             map[string]*toolCallState
	seenTouches       map[string]bool
}

func newTurnRecorder(st *store.Store, turnID int64, agentID, host, worktreePath string) *turnRecorder {
	r := &turnRecorder{
		store:        st,
		turnID:       turnID,
		agentID:      agentID,
		host:         host,
		worktreePath: worktreePath,
		tools:        make(map[string]*toolCallState),
		seenTouches:  make(map[string]bool),
	}
	r.itemSeq.Store(2)
	return r
}

func (r *turnRecorder) AgentText() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.textBuf.String()
}

func (r *turnRecorder) appendTranscriptLocked(ctx context.Context, item store.TranscriptItem) {
	if _, err := r.store.AppendTranscript(ctx, item); err != nil {
		if r.transcriptWarned {
			return
		}
		r.transcriptWarned = true
		if r.onTranscriptError != nil {
			r.onTranscriptError(err)
			return
		}
		reconcile.ReportTranscriptFailure(r.agentID, r.turnID, err)
	}
}

func (r *turnRecorder) RecordTouch(path, op string) {
	norm, ok := normalizeTouchPath(path, r.host, r.worktreePath)
	if !ok {
		return
	}
	key := op + ":" + norm
	r.mu.Lock()
	if r.seenTouches[key] {
		r.mu.Unlock()
		return
	}
	r.seenTouches[key] = true
	r.mu.Unlock()
	_ = r.store.RecordFileTouch(context.Background(), r.turnID, r.agentID, norm, op)
}

func (r *turnRecorder) flushThoughtLocked() {
	if r.thoughtBuf.Len() == 0 {
		return
	}
	txt := r.thoughtBuf.String()
	r.thoughtBuf.Reset()
	seq := int(r.itemSeq.Add(1))
	r.appendTranscriptLocked(context.Background(), store.TranscriptItem{
		TurnID:      r.turnID,
		AgentID:     r.agentID,
		ItemSeq:     seq,
		Kind:        "thought",
		ContentText: txt,
	})
}

func (r *turnRecorder) Flush() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushThoughtLocked()
	if r.textBuf.Len() > 0 {
		seq := int(r.itemSeq.Add(1))
		r.appendTranscriptLocked(context.Background(), store.TranscriptItem{
			TurnID:      r.turnID,
			AgentID:     r.agentID,
			ItemSeq:     seq,
			Kind:        "agent_text",
			ContentText: r.textBuf.String(),
		})
	}
}

func (r *turnRecorder) HandleUpdate(raw json.RawMessage) {
	var env struct {
		Update map[string]any `json:"update"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || env.Update == nil {
		return
	}
	u := env.Update
	kind, _ := u["sessionUpdate"].(string)

	r.mu.Lock()
	defer r.mu.Unlock()

	switch kind {
	case "agent_message_chunk":
		r.flushThoughtLocked()
		if content, ok := u["content"].(map[string]any); ok {
			if txt, _ := content["text"].(string); txt != "" {
				r.textBuf.WriteString(txt)
			}
		}

	case "agent_thought_chunk":
		if content, ok := u["content"].(map[string]any); ok {
			if txt, _ := content["text"].(string); txt != "" {
				r.thoughtBuf.WriteString(txt)
			}
		}

	case "tool_call", "tool_call_update":
		r.flushThoughtLocked()
		r.handleToolUpdateLocked(kind, u, raw)

	case "plan":
		r.flushThoughtLocked()
		seq := int(r.itemSeq.Add(1))
		r.appendTranscriptLocked(context.Background(), store.TranscriptItem{
			TurnID:      r.turnID,
			AgentID:     r.agentID,
			ItemSeq:     seq,
			Kind:        "plan",
			ContentText: string(raw),
			RawJSON:     string(raw),
		})
	}
}

func (r *turnRecorder) handleToolUpdateLocked(updateKind string, u map[string]any, raw json.RawMessage) {
	id, _ := u["toolCallId"].(string)
	name, _ := u["name"].(string)
	title, _ := u["title"].(string)
	tcKind, _ := u["kind"].(string)
	status, _ := u["status"].(string)

	rawInput := u["rawInput"]
	if rawInput == nil {
		rawInput = u["args"]
	}

	var st *toolCallState
	if id != "" {
		st = r.tools[id]
		if st == nil {
			st = &toolCallState{id: id}
			r.tools[id] = st
		}
		if name != "" {
			st.name = name
		}
		if title != "" {
			st.title = title
		}
		if tcKind != "" {
			st.kind = tcKind
		}
		if rawInput != nil {
			st.rawInput = rawInput
		}
	} else {
		st = &toolCallState{name: name, title: title, kind: tcKind, rawInput: rawInput}
	}

	resolvedName := st.title
	if resolvedName == "" {
		resolvedName = st.name
	}
	resolvedKind := st.kind

	// Record file touches ONLY for file operations (read/edit/write/delete/move), never shell execute cwd.
	if op, ok := fileTouchOp(resolvedKind); ok {
		if locs, ok := u["locations"].([]any); ok {
			for _, l := range locs {
				if lm, ok := l.(map[string]any); ok {
					if lp, _ := lm["path"].(string); lp != "" {
						norm, valid := normalizeTouchPath(lp, r.host, r.worktreePath)
						if valid {
							key := op + ":" + norm
							if !r.seenTouches[key] {
								r.seenTouches[key] = true
								_ = r.store.RecordFileTouch(context.Background(), r.turnID, r.agentID, norm, op)
							}
						}
					}
				}
			}
		}
	}

	outText := extractToolOutputText(u)
	exitCode := extractToolExitCode(u, outText)
	isTerminal := status == "completed" || status == "failed" || status == "cancelled"

	// Emit tool_call once when non-pending (or when already terminal), so deferred pending calls capture rawInput.
	if !st.emittedCall && (status != "pending" || isTerminal) {
		st.emittedCall = true
		callBody := formatToolCallText(resolvedName, st.rawInput)
		seq := int(r.itemSeq.Add(1))
		r.appendTranscriptLocked(context.Background(), store.TranscriptItem{
			TurnID:      r.turnID,
			AgentID:     r.agentID,
			ItemSeq:     seq,
			Kind:        "tool_call",
			ToolName:    resolvedName,
			ContentText: callBody,
			RawJSON:     string(raw),
		})
	}

	// Emit tool_result only on terminal updates (or status-less legacy updates with output).
	shouldEmitResult := isTerminal || (updateKind == "tool_call_update" && status == "" && outText != "") || (updateKind == "tool_call" && status == "" && outText != "")
	if shouldEmitResult && !st.emittedResult {
		st.emittedResult = true
		body := outText
		if body == "" {
			if status == "failed" {
				body = resolvedName + " (failed)"
			} else {
				body = resolvedName
			}
		}
		seq := int(r.itemSeq.Add(1))
		r.appendTranscriptLocked(context.Background(), store.TranscriptItem{
			TurnID:      r.turnID,
			AgentID:     r.agentID,
			ItemSeq:     seq,
			Kind:        "tool_result",
			ToolName:    resolvedName,
			ExitCode:    exitCode,
			ContentText: body,
			RawJSON:     string(raw),
		})
	}
}

func fileTouchOp(tcKind string) (string, bool) {
	switch strings.ToLower(tcKind) {
	case "read":
		return "read", true
	case "edit", "write", "delete", "move":
		return "edit", true
	default:
		return "", false
	}
}

func normalizeTouchPath(rawPath, host, worktreePath string) (string, bool) {
	p := strings.TrimSpace(rawPath)
	if p == "" || worktreePath == "" {
		return "", false
	}
	if host != "" && host != "local" {
		cleanWT := strings.TrimRight(filepath.ToSlash(worktreePath), "/")
		cleanP := filepath.ToSlash(p)
		if cleanP == cleanWT || cleanP == "." {
			return "", false
		}
		if strings.HasPrefix(cleanP, cleanWT+"/") {
			rel := strings.TrimPrefix(cleanP, cleanWT+"/")
			if rel == "" || strings.HasPrefix(rel, "..") {
				return "", false
			}
			return rel, true
		}
		if strings.HasPrefix(cleanP, "/") || strings.HasPrefix(cleanP, "..") {
			return "", false
		}
		return cleanP, true
	}

	absWT, err := filepath.Abs(worktreePath)
	if err != nil {
		return "", false
	}
	absP := p
	if !filepath.IsAbs(absP) {
		absP = filepath.Join(absWT, absP)
	}
	absP = filepath.Clean(absP)

	rel, err := filepath.Rel(absWT, absP)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	if info, err := os.Stat(absP); err == nil && info.IsDir() {
		return "", false
	}
	return filepath.ToSlash(rel), true
}

func formatToolCallText(toolName string, rawInput any) string {
	if rawInput == nil {
		return toolName
	}
	if m, ok := rawInput.(map[string]any); ok {
		for _, k := range []string{"command", "CommandLine", "code", "Path", "filePath", "path", "uri", "query"} {
			if s, _ := m[k].(string); strings.TrimSpace(s) != "" {
				if len(s) > 2000 {
					s = s[:2000] + "..."
				}
				if toolName != "" && toolName != s {
					return toolName + ": " + s
				}
				return s
			}
		}
		if tn, _ := m["ToolName"].(string); tn != "" {
			b, _ := json.Marshal(m["Arguments"])
			s := string(b)
			if len(s) > 2000 {
				s = s[:2000] + "..."
			}
			return tn + ": " + s
		}
	}
	b, err := json.Marshal(rawInput)
	if err != nil || len(b) == 0 || string(b) == "{}" || string(b) == "null" {
		return toolName
	}
	s := string(b)
	if len(s) > 2000 {
		s = s[:2000] + "..."
	}
	if toolName != "" {
		return toolName + ": " + s
	}
	return s
}

func extractToolOutputText(u map[string]any) string {
	var b strings.Builder
	appendText := func(s string) {
		if s == "" {
			return
		}
		if b.Len() > 0 && !strings.HasSuffix(b.String(), "\n") {
			b.WriteByte('\n')
		}
		b.WriteString(s)
	}

	// Some adapters put MCP content only in rawOutput.result. Keep
	// transport metadata in raw evidence, outside searchable text.
	arr, _ := u["content"].([]any)
	if len(arr) == 0 {
		ro, _ := u["rawOutput"].(map[string]any)
		result, _ := ro["result"].(map[string]any)
		arr, _ = result["content"].([]any)
	}
	if len(arr) > 0 {
		for _, el := range arr {
			m, ok := el.(map[string]any)
			if !ok {
				continue
			}
			// ACP standard nested content item: {"type":"content","content":{"type":"text","text":"..."}}
			if inner, ok := m["content"].(map[string]any); ok {
				if txt, _ := inner["text"].(string); txt != "" {
					appendText(txt)
					continue
				}
			}
			// Flat content item: {"type":"text","text":"..."}
			if txt, _ := m["text"].(string); txt != "" {
				appendText(txt)
				continue
			}
			// Diff content item: {"type":"diff","path":"..."}
			if dp, _ := m["path"].(string); dp != "" && m["type"] == "diff" {
				appendText("diff: " + dp)
			}
		}
	}

	if rawOut := u["rawOutput"]; rawOut != nil {
		switch ro := rawOut.(type) {
		case string:
			if b.Len() == 0 && ro != "" {
				appendText(ro)
			}
		case map[string]any:
			if errStr, _ := ro["error"].(string); errStr != "" && !strings.Contains(b.String(), errStr) {
				appendText("error: " + errStr)
			}
			if b.Len() == 0 {
				if outStr, _ := ro["output"].(string); outStr != "" {
					appendText(outStr)
				} else if stdout, _ := ro["stdout"].(string); stdout != "" {
					appendText(stdout)
				} else if txtStr, _ := ro["text"].(string); txtStr != "" {
					appendText(txtStr)
				}
			}
		}
	}
	return b.String()
}

var agyExitCodeRe = regexp.MustCompile(`(?m)^Command exited with code (\d+)\b`)

func extractToolExitCode(u map[string]any, outText string) *int {
	intFromAny := func(v any) (int, bool) {
		switch n := v.(type) {
		case float64:
			return int(n), true
		case int:
			return n, true
		case int64:
			return int(n), true
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return int(i), true
			}
		}
		return 0, false
	}

	for _, k := range []string{"exitCode", "exit_code", "exit"} {
		if n, ok := intFromAny(u[k]); ok {
			return &n
		}
	}
	if ro, ok := u["rawOutput"].(map[string]any); ok {
		for _, k := range []string{"exitCode", "exit_code", "exit"} {
			if n, ok := intFromAny(ro[k]); ok {
				return &n
			}
		}
		if meta, ok := ro["metadata"].(map[string]any); ok {
			for _, k := range []string{"exit", "exitCode", "exit_code"} {
				if n, ok := intFromAny(meta[k]); ok {
					return &n
				}
			}
		}
		if outStr, _ := ro["output"].(string); outStr != "" {
			if m := agyExitCodeRe.FindStringSubmatch(outStr); len(m) == 2 {
				if n, err := strconv.Atoi(m[1]); err == nil {
					return &n
				}
			}
		}
	}
	if outText != "" {
		if m := agyExitCodeRe.FindStringSubmatch(outText); len(m) == 2 {
			if n, err := strconv.Atoi(m[1]); err == nil {
				return &n
			}
		}
	}
	return nil
}
