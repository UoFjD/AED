package harness

import (
	"regexp"
	"strings"
	"sync"
)

// AdapterStatus is only exposed over the local control socket.
type AdapterStatus struct {
	RequestedModel  string `json:"requested_model,omitempty"`
	Selection       string `json:"selection,omitempty"`
	FailureStage    string `json:"failure_stage,omitempty"`
	Stderr          string `json:"stderr,omitempty"`
	ActiveTurnID    int64  `json:"active_turn_id,omitempty"`
	PromptStartedAt int64  `json:"prompt_started_at,omitempty"`
	LastUpdateAt    int64  `json:"last_update_at,omitempty"`
}

const stderrLimit = 64 << 10

type adapterDiagnostics struct {
	mu              sync.Mutex
	tail            []byte
	model           string
	selection       string
	failureStage    string
	activeTurnID    int64
	promptStartedAt int64
	lastUpdateAt    int64
}

func (d *adapterDiagnostics) setFailureStage(stage string) {
	d.mu.Lock()
	d.failureStage = stage
	d.mu.Unlock()
}

func (d *adapterDiagnostics) beginPrompt(turnID, nowMS int64) {
	d.mu.Lock()
	d.activeTurnID = turnID
	d.promptStartedAt = nowMS
	d.lastUpdateAt = 0
	d.mu.Unlock()
}

func (d *adapterDiagnostics) noteUpdate(turnID, nowMS int64) {
	d.mu.Lock()
	if turnID != 0 && d.activeTurnID == turnID {
		d.lastUpdateAt = nowMS
	}
	d.mu.Unlock()
}

func (d *adapterDiagnostics) endPrompt(turnID int64) {
	d.mu.Lock()
	if d.activeTurnID == turnID {
		d.activeTurnID = 0
		d.promptStartedAt = 0
		d.lastUpdateAt = 0
	}
	d.mu.Unlock()
}

func (d *adapterDiagnostics) Write(b []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := len(b)
	if n >= stderrLimit {
		d.tail = append(d.tail[:0], b[n-stderrLimit:]...)
	} else {
		if excess := len(d.tail) + n - stderrLimit; excess > 0 {
			d.tail = d.tail[:copy(d.tail, d.tail[excess:])]
		}
		d.tail = append(d.tail, b...)
	}
	return n, nil
}

// Discard entire sensitive lines, including JSON/CLI credentials.
var sensitiveLine = regexp.MustCompile(`(?i)token|password|passwd|secret|authorization|bearer|api[_ -]?key|cookie|sk-|[a-z0-9_+/=-]{32,}|://[^/ ]+@`)

func (d *adapterDiagnostics) snapshot() AdapterStatus {
	d.mu.Lock()
	s := AdapterStatus{
		RequestedModel:  d.model,
		Selection:       d.selection,
		FailureStage:    d.failureStage,
		ActiveTurnID:    d.activeTurnID,
		PromptStartedAt: d.promptStartedAt,
		LastUpdateAt:    d.lastUpdateAt,
	}
	tail := string(d.tail)
	d.mu.Unlock()
	if len(tail) == stderrLimit {
		_, tail, _ = strings.Cut(tail, "\n")
	}
	lines := strings.Split(strings.TrimSpace(tail), "\n")
	if len(lines) > 8 {
		lines = lines[len(lines)-8:]
	}
	for i, line := range lines {
		if sensitiveLine.MatchString(line) {
			lines[i] = "[redacted]"
		} else if len(line) > 512 {
			lines[i] = line[:512] + "…"
		}
	}
	s.Stderr = strings.Join(lines, "\n")
	return s
}

func (p *Pool) AdapterStatuses() map[string]AdapterStatus {
	p.mu.RLock()
	entries := make(map[string]*adapterDiagnostics, len(p.diagnostics))
	for id, d := range p.diagnostics {
		entries[id] = d
	}
	p.mu.RUnlock()
	result := make(map[string]AdapterStatus, len(entries))
	for id, d := range entries {
		result[id] = d.snapshot()
	}
	return result
}
