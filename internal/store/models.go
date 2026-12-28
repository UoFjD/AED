package store

import "errors"

var (
	ErrNotFound    = errors.New("not found")
	ErrCASConflict = errors.New("cas conflict")
	ErrStaleLease  = errors.New("stale lease")
)

type GitAnchor struct {
	Host       string `json:"host"`
	Cwd        string `json:"cwd"`
	Branch     string `json:"branch"`
	HeadSHA    string `json:"head_sha"`
	DirtyCount int    `json:"dirty_count"`
}

type Agent struct {
	ID               string   `json:"id"`
	ParentID         string   `json:"parent_id,omitempty"`
	Preset           string   `json:"preset"`
	Host             string   `json:"host"`
	WorktreeMode     string   `json:"worktree_mode"`
	WorktreePath     string   `json:"worktree_path"`
	GitBranch        string   `json:"git_branch,omitempty"`
	ACPSessionID     string   `json:"acp_session_id,omitempty"`
	State            string   `json:"state"`
	MaskNonIRQ       bool     `json:"mask_non_irq"`
	Capabilities     []string `json:"capabilities"`
	TurnsUsed        int      `json:"turns_used"`
	MaxTurns         int      `json:"max_turns"`
	ExpiresAt        *int64   `json:"expires_at,omitempty"`
	LastInboxAckSeq  int64    `json:"last_inbox_ack_seq"`
	LastWakeEvalSeq  int64    `json:"last_wake_eval_seq"`
	ContextTokensEst int      `json:"context_tokens_est"`
	CreatedAt        int64    `json:"created_at"`
}

// RemainingTurns is the visible balance. SQLite retains signed allocation debt.
func (a Agent) RemainingTurns() int { return max(0, a.MaxTurns-a.TurnsUsed) }

type Event struct {
	Seq             int64      `json:"seq"`
	Topic           string     `json:"topic"`
	EffectiveTarget string     `json:"effective_target,omitempty"`
	Sender          string     `json:"sender"`
	CausationTurnID *int64     `json:"causation_turn_id,omitempty"`
	CausationSeq    *int64     `json:"causation_seq,omitempty"`
	GroundingTTL    int        `json:"grounding_ttl"`
	FenceEpoch      *int64     `json:"fence_epoch,omitempty"`
	ReplyTo         string     `json:"reply_to,omitempty"`
	GitAnchor       *GitAnchor `json:"git_anchor,omitempty"`
	PayloadJSON     string     `json:"payload_json"`
	CreatedAt       int64      `json:"created_at"`
}

type Subscription struct {
	AgentID      string `json:"agent_id"`
	TopicFilter  string `json:"topic_filter"`
	Wake         bool   `json:"wake"` // Derived for API compatibility.
	WakeSinceSeq *int64 `json:"wake_since_seq"`
	CreatedSeq   int64  `json:"created_seq"`
}

type Wait struct {
	ID            string   `json:"id"`
	AgentID       string   `json:"agent_id"`
	ArmedAtSeq    int64    `json:"armed_at_seq"`
	ArmedTTL      int      `json:"armed_ttl"`
	AnyFilters    []string `json:"any_filters,omitempty"`
	AllFilters    []string `json:"all_filters,omitempty"`
	ObligationIDs []string `json:"obligation_ids,omitempty"`
	DeadlineMS    *int64   `json:"deadline_ms,omitempty"`
	Status        string   `json:"status"`
	TriggeredBy   string   `json:"triggered_by,omitempty"`
	CreatedAt     int64    `json:"created_at"`
}

type Slot struct {
	Key           string `json:"key"`
	Version       int    `json:"version"`
	ContentJSON   string `json:"content_json"`
	Summary       string `json:"summary"`
	UpdatedBy     string `json:"updated_by"`
	UpdatedTurnID *int64 `json:"updated_turn_id,omitempty"`
	UpdatedAt     int64  `json:"updated_at"`
}

type SlotDiff struct {
	Added   []string `json:"added,omitempty"`
	Changed []string `json:"changed,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

type Obligation struct {
	ID              string     `json:"id"`
	ParentID        string     `json:"parent_id,omitempty"`
	Issuer          string     `json:"issuer"`
	Assignee        string     `json:"assignee"`
	Title           string     `json:"title"`
	SpecJSON        string     `json:"spec_json"`
	RequireCleanGit bool       `json:"require_clean_git"`
	Status          string     `json:"status"`
	ResultJSON      string     `json:"result_json,omitempty"`
	ResolvedGit     *GitAnchor `json:"resolved_git,omitempty"`
	CreatedSeq      int64      `json:"created_seq"`
	UpdatedSeq      int64      `json:"updated_seq"`
}

type Lease struct {
	Resource    string `json:"resource"`
	Holder      string `json:"holder,omitempty"`
	Epoch       int64  `json:"epoch"`
	Scope       string `json:"scope"`
	BoundTurnID *int64 `json:"bound_turn_id,omitempty"`
	ExpiresAt   *int64 `json:"expires_at,omitempty"`
}

type Turn struct {
	ID             int64      `json:"id"`
	AgentID        string     `json:"agent_id"`
	TriggerSeqs    []int64    `json:"trigger_seqs"`
	InheritedTTL   int        `json:"inherited_ttl"`
	Status         string     `json:"status"` // "pending" | "running" | "completed" | "interrupted"
	WakeType       string     `json:"wake_type,omitempty"`
	WaitID         string     `json:"wait_id,omitempty"`
	HumanPrompt    string     `json:"human_prompt,omitempty"`
	GitStart       *GitAnchor `json:"git_start,omitempty"`
	GitEnd         *GitAnchor `json:"git_end,omitempty"`
	InputTokens    int        `json:"input_tokens"`
	CachedTokens   int        `json:"cached_tokens"`
	OutputTokens   int        `json:"output_tokens"`
	StopReason     string     `json:"stop_reason,omitempty"`
	StartedAt      int64      `json:"started_at"`
	EndedAt        *int64     `json:"ended_at,omitempty"`
	AcknowledgedAt *int64     `json:"acknowledged_at,omitempty"`
	Truncated      bool       `json:"truncated,omitempty"`
}

type WakeCommitParams struct {
	MaxTotalTurns  int
	ExpectedWatch  *WatchState
	AgentID        string
	TriggerSeqs    []int64
	InheritedTTL   int
	WakeType       string
	WaitID         string
	TriggeredBy    string
	AdvanceWakeSeq int64
	ResetMask      bool
	HumanPrompt    string
	GitStart       *GitAnchor
}

type TranscriptItem struct {
	ID          int64  `json:"id"`
	TurnID      int64  `json:"turn_id"`
	AgentID     string `json:"agent_id"`
	ItemSeq     int    `json:"item_seq"`
	Kind        string `json:"kind"`
	ToolName    string `json:"tool_name,omitempty"`
	ExitCode    *int   `json:"exit_code,omitempty"`
	ContentText string `json:"content_text"`
	RawJSON     string `json:"raw_json,omitempty"`
	Truncated   bool   `json:"truncated,omitempty"`
	CreatedAt   int64  `json:"created_at"`
}

type FileTouch struct {
	ID        int64  `json:"id"`
	TurnID    int64  `json:"turn_id"`
	AgentID   string `json:"agent_id"`
	FilePath  string `json:"file_path"`
	Op        string `json:"op"`
	CreatedAt int64  `json:"created_at"`
}
