package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

// ReportTranscriptFailure writes a content-free operator diagnostic to stderr
// (captured in daemon.log by the daemon launcher).
func ReportTranscriptFailure(agentID string, turnID int64, err error) {
	msg := strings.ReplaceAll(err.Error(), "\r", " ")
	msg = strings.ReplaceAll(msg, "\n", " ")
	_, _ = fmt.Fprintf(os.Stderr, "aed: transcript persistence failed: agent=%s turn=%d error=%s\n", agentID, turnID, msg)
}

type TurnInput struct {
	TurnID            int64
	AgentID           string
	TurnNumber        int
	StartSeq          int64
	TriggerSeqs       []int64
	InheritedTTL      int
	Prompt            string
	OnUpdate          func(any)
	OnTranscriptError func(error)
}

type TurnOutput struct {
	TurnID       int64
	AgentID      string
	StopReason   string
	AgentText    string
	InputTokens  int
	CachedTokens int
	OutputTokens int
	FileTouches  []string
}

type TurnRunner interface {
	RunTurn(ctx context.Context, in TurnInput) (*TurnOutput, error)
	CancelTurn(ctx context.Context, agentID string) error
}

type GitSampler func(ctx context.Context, agent store.Agent) (*store.GitAnchor, error)

type activeTurnState struct {
	turnID   int64
	startSeq int64
	ttl      int
	cancel   context.CancelFunc
}

type pendingDebounce struct {
	firstSeen  time.Time
	timer      *time.Timer
	fast       bool
	lastMaxSeq int64
}

type humanPromptReq struct {
	text      string
	eventSeq  int64
	onUpdate  func(any)
	done      chan humanPromptResp
	cancelled bool
}

type humanPromptResp struct {
	out *TurnOutput
	err error
}

type Reconciler struct {
	cfg        *config.Config
	store      *store.Store
	hub        *hub.Hub
	runner     TurnRunner
	gitSampler GitSampler

	baseCtx context.Context
	cancel  context.CancelFunc
	trigger chan struct{}
	wg      sync.WaitGroup

	createMu           sync.Mutex // serializes total-turn quota checks with new turn commits
	mu                 sync.Mutex
	flatlined          bool
	activeTurns        map[string]*activeTurnState
	debounces          map[string]*pendingDebounce
	ttlAlerted         map[int64]bool
	recoveryNotice     map[string]int64
	humanQueue         []*humanPromptReq
	deadlockTimer      *time.Timer
	deadlockAlertedSig string
	deadlockDelay      time.Duration
	fastDelay          time.Duration
	maxWaitCap         time.Duration
	onAgentExpired     func(ctx context.Context, agent store.Agent)
}

func New(cfg *config.Config, st *store.Store, hb *hub.Hub, runner TurnRunner, gitSampler GitSampler) *Reconciler {
	r := &Reconciler{
		cfg:            cfg,
		store:          st,
		hub:            hb,
		runner:         runner,
		gitSampler:     gitSampler,
		trigger:        make(chan struct{}, 1),
		activeTurns:    make(map[string]*activeTurnState),
		debounces:      make(map[string]*pendingDebounce),
		ttlAlerted:     make(map[int64]bool),
		recoveryNotice: make(map[string]int64),
		deadlockDelay:  2 * time.Second,
		fastDelay:      50 * time.Millisecond,
		maxWaitCap:     2000 * time.Millisecond,
	}
	hb.OnIngressEvent(func(ev store.Event) {
		r.TriggerReconcile()
	})
	return r
}

func (r *Reconciler) SetOnAgentExpired(fn func(ctx context.Context, agent store.Agent)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onAgentExpired = fn
}

func (r *Reconciler) SetRecoveryNotice(agentID string, prevTurn int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recoveryNotice[agentID] = prevTurn
}

func (r *Reconciler) Start(ctx context.Context) error {
	r.baseCtx, r.cancel = context.WithCancel(ctx)
	// P0-3 crash recovery: mark any leftover 'running' turns from a prior crash as interrupted
	// so affected agents get recovery-notice without blindly re-running partial side effects.
	affected, err := r.store.MarkInterruptedRunningTurns(ctx)
	if err != nil {
		r.cancel()
		return fmt.Errorf("recover interrupted turns: %w", err)
	}
	for aid, tid := range affected {
		r.SetRecoveryNotice(aid, tid)
	}
	r.wg.Add(1)
	go r.loop()
	r.TriggerReconcile()
	return nil
}

func (r *Reconciler) Stop() {
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Lock()
	for id, db := range r.debounces {
		db.timer.Stop()
		delete(r.debounces, id)
	}
	if r.deadlockTimer != nil {
		r.deadlockTimer.Stop()
		r.deadlockTimer = nil
	}
	for _, at := range r.activeTurns {
		at.cancel()
	}
	r.mu.Unlock()
	r.wg.Wait()
}

func (r *Reconciler) TriggerReconcile() {
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

func (r *Reconciler) IsFlatlined() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flatlined
}

func (r *Reconciler) ActiveTurn(agentID string) (turnID int64, startSeq int64, ttl int, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	at, exists := r.activeTurns[agentID]
	if !exists {
		return 0, 0, 0, false
	}
	return at.turnID, at.startSeq, at.ttl, true
}

func (r *Reconciler) Shock(ctx context.Context, agentID, msg string) error {
	if _, err := r.store.GetAgent(ctx, agentID); err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string]string{"shock": msg})
	_, err := r.hub.Ingress(ctx, hub.IngressRequest{
		Topic:           "inbox/" + agentID,
		EffectiveTarget: agentID,
		Sender:          "human:shock",
		PayloadJSON:     string(payload),
	})
	return err
}

func (r *Reconciler) Flatline(ctx context.Context) error {
	r.mu.Lock()
	r.flatlined = true
	for id, db := range r.debounces {
		db.timer.Stop()
		delete(r.debounces, id)
	}
	if r.deadlockTimer != nil {
		r.deadlockTimer.Stop()
		r.deadlockTimer = nil
	}
	var runningIDs []string
	for id, at := range r.activeTurns {
		runningIDs = append(runningIDs, id)
		at.cancel()
	}
	r.mu.Unlock()

	for _, id := range runningIDs {
		if r.runner != nil {
			_ = r.runner.CancelTurn(ctx, id)
		}
	}
	ttl := 0
	_, _ = r.hub.Ingress(ctx, hub.IngressRequest{
		Topic:        "irq/critical/flatline",
		Sender:       "human:cli",
		GroundingTTL: &ttl,
		PayloadJSON:  `{"flatlined":true}`,
	})
	return nil
}

func (r *Reconciler) Resume(ctx context.Context) error {
	r.mu.Lock()
	r.flatlined = false
	r.deadlockAlertedSig = ""
	r.mu.Unlock()
	r.TriggerReconcile()
	return nil
}

func (r *Reconciler) CancelMasterTurn(ctx context.Context) error {
	lease, err := r.store.GetLease(ctx, "role/master")
	if err != nil || lease.Holder == "" {
		return fmt.Errorf("no active master")
	}
	r.mu.Lock()
	at, running := r.activeTurns[lease.Holder]
	if running {
		at.cancel()
	}
	r.mu.Unlock()
	if running && r.runner != nil {
		return r.runner.CancelTurn(ctx, lease.Holder)
	}
	return nil
}

func masterEligibilityError(masterID string, agents []store.Agent) error {
	if masterID == "" {
		return fmt.Errorf("no eligible master (role/master has no holder)")
	}
	for _, ag := range agents {
		if ag.ID != masterID {
			continue
		}
		if ag.State == "fault" {
			return fmt.Errorf("no eligible master (master %q is fault)", masterID)
		}
		if ag.State == "stopped" {
			return fmt.Errorf("no eligible master (master %q is stopped)", masterID)
		}
		if ag.TurnsUsed >= ag.MaxTurns {
			return fmt.Errorf("no eligible master (master %q exhausted max_turns)", masterID)
		}
		return nil
	}
	return fmt.Errorf("no eligible master (master %q not found)", masterID)
}

func (r *Reconciler) failQueuedHumanPrompts(err error) {
	r.mu.Lock()
	reqs := r.humanQueue
	r.humanQueue = nil
	r.mu.Unlock()
	for _, req := range reqs {
		req.done <- humanPromptResp{err: err}
	}
}

func (r *Reconciler) cancelQueuedHumanPrompt(req *humanPromptReq) {
	r.mu.Lock()
	defer r.mu.Unlock()
	req.cancelled = true
	for i, queued := range r.humanQueue {
		if queued == req {
			r.humanQueue = append(r.humanQueue[:i], r.humanQueue[i+1:]...)
			break
		}
	}
}

type launchResult int

const (
	launchDeferred launchResult = iota
	launchStarted
	launchRejected
)

func (r *Reconciler) maxConcurrentTurns() int {
	if r.cfg == nil {
		return 0
	}
	return r.cfg.Instance.MaxConcurrentTurns
}

func (r *Reconciler) hasConcurrentCapacityLocked() bool {
	limit := r.maxConcurrentTurns()
	return limit <= 0 || len(r.activeTurns) < limit
}

func (r *Reconciler) totalTurnsExhausted(ctx context.Context) (bool, error) {
	if r.cfg == nil || r.cfg.Instance.MaxTotalTurns <= 0 {
		return false, nil
	}
	n, err := r.store.CountTurns(ctx)
	if err != nil {
		return false, err
	}
	return n >= r.cfg.Instance.MaxTotalTurns, nil
}

func (r *Reconciler) totalTurnsExhaustedError() error {
	limit := 0
	if r.cfg != nil {
		limit = r.cfg.Instance.MaxTotalTurns
	}
	return fmt.Errorf("human prompt refused: instance max_total_turns=%d reached (turn budget exhausted)", limit)
}

func (r *Reconciler) QueueHumanPrompt(ctx context.Context, text string, onUpdate func(any)) (*TurnOutput, error) {
	exhausted, err := r.totalTurnsExhausted(ctx)
	if err != nil {
		return nil, fmt.Errorf("check total turn limit: %w", err)
	}
	if exhausted {
		return nil, r.totalTurnsExhaustedError()
	}
	payload, _ := json.Marshal(map[string]string{"prompt": text})
	res, err := r.hub.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/master",
		Sender:      "human:acp",
		PayloadJSON: string(payload),
	})
	if err != nil {
		return nil, err
	}

	req := &humanPromptReq{
		text:     text,
		eventSeq: res.Event.Seq,
		onUpdate: onUpdate,
		done:     make(chan humanPromptResp, 1),
	}
	r.mu.Lock()
	if r.flatlined {
		r.mu.Unlock()
		return nil, fmt.Errorf("human prompt rejected: instance is flatlined")
	}
	r.humanQueue = append(r.humanQueue, req)
	r.mu.Unlock()
	r.TriggerReconcile()

	select {
	case resp := <-req.done:
		return resp.out, resp.err
	case <-ctx.Done():
		r.cancelQueuedHumanPrompt(req)
		select {
		case resp := <-req.done:
			return resp.out, resp.err
		default:
			return nil, ctx.Err()
		}
	}
}

func (r *Reconciler) loop() {
	defer r.wg.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-r.baseCtx.Done():
			return
		case <-r.trigger:
			r.reconcileOnce()
		case <-ticker.C:
			r.reconcileOnce()
		}
	}
}

func isHumanACPInboxMasterEvent(ev store.Event) bool {
	return ev.Sender == "human:acp" && ev.Topic == "inbox/master"
}

type wakeCandidate struct {
	watch       *store.WatchState
	agent       store.Agent
	wakeType    string
	waitID      string
	armedTTL    int
	events      []store.Event
	fast        bool
	timeoutWait bool
	humanReq    *humanPromptReq
}

func (r *Reconciler) reconcileOnce() {
	ctx := r.baseCtx
	if ctx == nil || ctx.Err() != nil {
		return
	}

	r.mu.Lock()
	if r.flatlined {
		r.mu.Unlock()
		r.failQueuedHumanPrompts(fmt.Errorf("human prompt rejected: instance is flatlined"))
		return
	}
	r.mu.Unlock()

	now := time.Now().UnixMilli()

	// 1. Expire TTL leases
	if expired, err := r.store.ExpireLeases(ctx, now); err == nil {
		ttl0 := 0
		for _, l := range expired {
			p, _ := json.Marshal(map[string]any{"resource": l.Resource, "previous_holder": l.Holder, "epoch": l.Epoch})
			_, _ = r.hub.Ingress(ctx, hub.IngressRequest{
				Topic:        "sys/lease/" + l.Resource + "/expired",
				Sender:       "sys:kernel",
				GroundingTTL: &ttl0,
				PayloadJSON:  string(p),
			})
		}
	}

	agents, err := r.store.ListAgents(ctx)
	if err != nil {
		return
	}

	// Expire temporary spawned agents
	for i, ag := range agents {
		if ag.State != "stopped" && ag.ExpiresAt != nil && *ag.ExpiresAt <= now {
			r.mu.Lock()
			_, running := r.activeTurns[ag.ID]
			cb := r.onAgentExpired
			r.mu.Unlock()
			if !running {
				agents[i].State = "stopped"
				_ = r.store.CancelWaitsForAgent(ctx, ag.ID)
				_ = r.store.UpdateAgentState(ctx, ag.ID, "stopped")
				if cb != nil {
					cb(ctx, ag)
				}
			}
		}
	}

	masterID := ""
	if lease, err := r.store.GetLease(ctx, "role/master"); err == nil {
		masterID = lease.Holder
	}

	r.mu.Lock()
	hasQueuedHumanPrompts := len(r.humanQueue) > 0
	r.mu.Unlock()
	if hasQueuedHumanPrompts {
		if err := masterEligibilityError(masterID, agents); err != nil {
			r.failQueuedHumanPrompts(fmt.Errorf("human prompt rejected: %w", err))
		}
	}

	anyRunning := false
	for _, ag := range agents {
		if ag.State == "stopped" || ag.State == "fault" {
			continue
		}
		r.mu.Lock()
		_, running := r.activeTurns[ag.ID]
		r.mu.Unlock()
		if running || ag.State == "running" {
			anyRunning = true
			continue
		}
		if ag.TurnsUsed >= ag.MaxTurns {
			_ = r.store.UpdateAgentState(ctx, ag.ID, "stopped")
			_ = r.store.CancelWaitsForAgent(ctx, ag.ID)
			r.mu.Lock()
			cb := r.onAgentExpired
			r.mu.Unlock()
			if cb != nil {
				cb(ctx, ag)
			}
			continue
		}

		// Priority 0 (P0-3): Replay any atomically committed 'pending' turn left over from a crash
		if pending, err := r.store.ListPendingTurns(ctx, ag.ID); err == nil && len(pending) > 0 {
			if r.dispatchExistingTurn(ag, &pending[0], nil) {
				anyRunning = true
			}
			continue
		}

		// Priority 1: Queued human prompt for current Master
		if ag.ID == masterID {
			r.mu.Lock()
			var hreq *humanPromptReq
			if len(r.humanQueue) > 0 {
				hreq = r.humanQueue[0]
			}
			r.mu.Unlock()
			if hreq != nil {
				res := r.launchTurn(wakeCandidate{
					agent:    ag,
					wakeType: "human_prompt",
					fast:     true,
					humanReq: hreq,
				})
				if res != launchDeferred {
					r.mu.Lock()
					if len(r.humanQueue) > 0 && r.humanQueue[0] == hreq {
						r.humanQueue = r.humanQueue[1:]
					}
					r.mu.Unlock()
				}
				if res == launchStarted {
					anyRunning = true
				}
				continue
			}
		}

		// Priority 2 & 3: Evaluate await predicates and wake subscriptions
		cand := r.evaluateAgent(ctx, ag, now)
		if cand != nil {
			r.scheduleDebounce(*cand)
		}
	}

	// Quiescent Deadlock Check (PRD §6.4)
	r.checkDeadlock(ctx, anyRunning)
}

func (r *Reconciler) evaluateAgent(ctx context.Context, ag store.Agent, now int64) *wakeCandidate {
	// Check armed waits first (not masked by mask_non_irq)
	var awaitedOblTopics map[string]bool
	var awaitedSinceSeq int64
	waits, err := r.store.ListArmedWaits(ctx, ag.ID)
	if err == nil && len(waits) > 0 {
		w := waits[0]
		matched, evs, timedOut := r.evalWaitPredicate(ctx, w, now)
		if matched {
			wt := "await_triggered"
			if timedOut {
				wt = "await_timeout"
			}
			return &wakeCandidate{
				agent:       ag,
				wakeType:    wt,
				waitID:      w.ID,
				armedTTL:    w.ArmedTTL,
				events:      evs,
				fast:        true,
				timeoutWait: timedOut,
			}
		}
		// While an armed wait is explicitly waiting on a set of obligations (AND barrier),
		// suppress premature wakeups from partial single-obligation resolutions on those IDs.
		if len(w.ObligationIDs) > 0 {
			awaitedOblTopics = make(map[string]bool, len(w.ObligationIDs))
			awaitedSinceSeq = w.ArmedAtSeq
			for _, oid := range w.ObligationIDs {
				awaitedOblTopics["sys/obligation/"+oid] = true
			}
		}
	}

	// Check wake subscriptions and effective_target == ag.ID
	watch, evs, delivered, err := r.store.ReadWakeScan(ctx, ag.ID, ag.LastWakeEvalSeq)
	if err != nil || len(evs) == 0 {
		return nil
	}
	ag.MaskNonIRQ = watch.MaskNonIRQ
	var matched []store.Event
	var contiguousSafeSeq int64
	sawPendingMatch := false
	fast := false
	for _, ev := range evs {
		if delivered[ev.Seq] {
			if !sawPendingMatch && !ag.MaskNonIRQ {
				contiguousSafeSeq = ev.Seq
			}
			continue
		}
		if ev.Sender == "agent:"+ag.ID {
			if !sawPendingMatch && !ag.MaskNonIRQ {
				contiguousSafeSeq = ev.Seq
			}
			continue
		}
		// ACP human prompts are delivered only through the dedicated human_prompt queue.
		// Keep the event audited/inbox-visible, but never let a broad watch or a role
		// switch turn it into an ordinary subscription wake (before or after dispatch).
		if isHumanACPInboxMasterEvent(ev) {
			if !sawPendingMatch && !ag.MaskNonIRQ {
				contiguousSafeSeq = ev.Seq
			}
			continue
		}
		isNMI := config.TopicMatch("irq/critical/#", ev.Topic)
		if ag.MaskNonIRQ && !isNMI {
			continue
		}
		if awaitedOblTopics != nil && ev.Seq > awaitedSinceSeq && awaitedOblTopics[ev.Topic] {
			// Hold back partial obligation resolution until the armed multi-obligation AND barrier completes.
			sawPendingMatch = true
			continue
		}

		hit := ev.EffectiveTarget == ag.ID
		if !hit {
			for _, sub := range watch.Subscriptions {
				if sub.WakeSinceSeq != nil && ev.Seq > *sub.WakeSinceSeq && config.TopicMatch(sub.TopicFilter, ev.Topic) {
					hit = true
					break
				}
			}
		}
		if !hit {
			if !sawPendingMatch && !ag.MaskNonIRQ {
				contiguousSafeSeq = ev.Seq
			}
			continue
		}

		if ev.GroundingTTL <= 0 {
			// Grounding TTL exhausted: suppress wakeup and emit one-shot irq/warn/ttl_exhausted
			if strings.HasPrefix(ev.Sender, "agent:") {
				r.emitTTLExhaustedOnce(ctx, ev, ag.ID)
			}
			if !sawPendingMatch && !ag.MaskNonIRQ {
				contiguousSafeSeq = ev.Seq
			}
			continue
		}

		sawPendingMatch = true
		matched = append(matched, ev)
		if isNMI || ev.EffectiveTarget == ag.ID || ev.Topic == "inbox/"+ag.ID || ev.Topic == "inbox/master" {
			fast = true
		}
	}

	// Advance watermark over scanned contiguous non-matching events when unmasked so scanning stays bounded.
	if contiguousSafeSeq > ag.LastWakeEvalSeq && !ag.MaskNonIRQ {
		_ = r.store.UpdateAgentCursors(ctx, ag.ID, &contiguousSafeSeq, nil)
	}

	if len(matched) == 0 {
		return nil
	}
	return &wakeCandidate{
		agent:    ag,
		wakeType: "subscription",
		watch:    &watch,
		events:   matched,
		fast:     fast,
	}
}

func (r *Reconciler) evalWaitPredicate(ctx context.Context, w store.Wait, now int64) (matched bool, evs []store.Event, timedOut bool) {
	deadlinePassed := false
	var cutoff int64
	if w.DeadlineMS != nil && now >= *w.DeadlineMS {
		deadlinePassed = true
		cutoff = *w.DeadlineMS
	}

	hasAny := len(w.AnyFilters) > 0
	hasAll := len(w.AllFilters) > 0
	hasObl := len(w.ObligationIDs) > 0
	if !hasAny && !hasAll && !hasObl {
		if deadlinePassed {
			return true, nil, true
		}
		return false, nil, false
	}

	sinceEvs, err := r.store.ListAllEventsSince(ctx, w.ArmedAtSeq)
	if err != nil {
		return false, nil, false
	}
	if deadlinePassed {
		eligible := sinceEvs[:0]
		for _, ev := range sinceEvs {
			if ev.CreatedAt <= cutoff {
				eligible = append(eligible, ev)
			}
		}
		sinceEvs = eligible
	}

	notMatched := func() (bool, []store.Event, bool) {
		if deadlinePassed {
			return true, nil, true
		}
		return false, nil, false
	}

	seenSeq := map[int64]bool{}
	var collected []store.Event
	addEv := func(ev store.Event) {
		if !seenSeq[ev.Seq] {
			seenSeq[ev.Seq] = true
			collected = append(collected, ev)
		}
	}

	// Clause 1: any_filters
	if hasAny {
		anyHit := false
		for _, ev := range sinceEvs {
			if ev.GroundingTTL <= 0 || ev.Sender == "agent:"+w.AgentID || isHumanACPInboxMasterEvent(ev) {
				continue
			}
			for _, f := range w.AnyFilters {
				if config.TopicMatch(f, ev.Topic) {
					anyHit = true
					addEv(ev)
					break
				}
			}
		}
		if !anyHit {
			return notMatched()
		}
	}

	// Clause 2: all_filters
	if hasAll {
		for _, f := range w.AllFilters {
			fHit := false
			for _, ev := range sinceEvs {
				if ev.GroundingTTL <= 0 || ev.Sender == "agent:"+w.AgentID || isHumanACPInboxMasterEvent(ev) {
					continue
				}
				if config.TopicMatch(f, ev.Topic) {
					fHit = true
					addEv(ev)
				}
			}
			if !fHit {
				return notMatched()
			}
		}
	}

	// Clause 3: obligations all terminal
	if hasObl {
		for _, oid := range w.ObligationIDs {
			o, err := r.store.GetObligation(ctx, oid)
			if err == store.ErrNotFound {
				return notMatched()
			}
			if err != nil {
				return false, nil, false
			}
			if o.Status != "resolved" && o.Status != "blocked" && o.Status != "cancelled" {
				return notMatched()
			}
			if deadlinePassed && o.UpdatedSeq > 0 {
				updEvs, err := r.store.GetEventsBySeqs(ctx, []int64{o.UpdatedSeq})
				if err != nil {
					return false, nil, false
				}
				if len(updEvs) > 0 && updEvs[0].CreatedAt > cutoff {
					return notMatched()
				}
			}
			// Collect corresponding obligation events from other actors (skip self-emitted open events)
			for _, ev := range sinceEvs {
				if ev.Topic == "sys/obligation/"+oid && ev.Sender != "agent:"+w.AgentID {
					addEv(ev)
				}
			}
		}
	}

	sort.Slice(collected, func(i, j int) bool { return collected[i].Seq < collected[j].Seq })
	return true, collected, false
}

func (r *Reconciler) emitTTLExhaustedOnce(ctx context.Context, ev store.Event, targetAgent string) {
	r.mu.Lock()
	if r.ttlAlerted[ev.Seq] {
		r.mu.Unlock()
		return
	}
	r.ttlAlerted[ev.Seq] = true
	r.mu.Unlock()

	p, _ := json.Marshal(map[string]any{
		"exhausted_seq": ev.Seq,
		"topic":         ev.Topic,
		"sender":        ev.Sender,
		"suppressed":    targetAgent,
	})
	ttl0 := 0
	_, _ = r.hub.Ingress(ctx, hub.IngressRequest{
		Topic:        "irq/warn/ttl_exhausted",
		Sender:       "sys:kernel",
		GroundingTTL: &ttl0,
		PayloadJSON:  string(p),
	})
}

func (r *Reconciler) scheduleDebounce(cand wakeCandidate) {
	agentID := cand.agent.ID
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.flatlined {
		return
	}
	if _, running := r.activeTurns[agentID]; running {
		return
	}

	delay := time.Duration(r.cfg.Instance.WakeDebounceMS) * time.Millisecond
	if delay <= 0 {
		delay = 500 * time.Millisecond
	}
	if cand.fast {
		delay = r.fastDelay
	}

	var maxSeq int64
	for _, ev := range cand.events {
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
	}

	now := time.Now()
	if existing, ok := r.debounces[agentID]; ok {
		// Upgrade to fast if needed
		if cand.fast && !existing.fast {
			existing.fast = true
			existing.lastMaxSeq = maxSeq
			existing.timer.Reset(r.fastDelay)
			return
		}
		// Do not reset debounce timer if no newer events have arrived since last schedule
		if maxSeq <= existing.lastMaxSeq {
			return
		}
		existing.lastMaxSeq = maxSeq
		elapsed := now.Sub(existing.firstSeen)
		remCap := r.maxWaitCap - elapsed
		if remCap <= 0 {
			return
		}
		nextDelay := delay
		if nextDelay > remCap {
			nextDelay = remCap
		}
		existing.timer.Reset(nextDelay)
		return
	}

	db := &pendingDebounce{
		firstSeen:  now,
		fast:       cand.fast,
		lastMaxSeq: maxSeq,
	}
	db.timer = time.AfterFunc(delay, func() {
		r.fireDebounce(agentID)
	})
	r.debounces[agentID] = db
}

func (r *Reconciler) fireDebounce(agentID string) {
	ctx := r.baseCtx
	if ctx == nil || ctx.Err() != nil {
		return
	}
	r.mu.Lock()
	delete(r.debounces, agentID)
	if r.flatlined {
		r.mu.Unlock()
		return
	}
	if _, running := r.activeTurns[agentID]; running {
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	ag, err := r.store.GetAgent(ctx, agentID)
	if err != nil || ag.State != "idle" || ag.TurnsUsed >= ag.MaxTurns {
		return
	}
	cand := r.evaluateAgent(ctx, *ag, time.Now().UnixMilli())
	if cand == nil {
		return
	}
	r.launchTurn(*cand)
}

func (r *Reconciler) launchTurn(cand wakeCandidate) launchResult {
	ctx := r.baseCtx
	ag := cand.agent

	r.createMu.Lock()
	defer r.createMu.Unlock()

	exhausted, err := r.totalTurnsExhausted(ctx)
	if err != nil {
		if cand.humanReq != nil {
			cand.humanReq.done <- humanPromptResp{err: fmt.Errorf("check total turn limit: %w", err)}
		}
		return launchRejected
	}
	if exhausted {
		if cand.humanReq != nil {
			cand.humanReq.done <- humanPromptResp{err: r.totalTurnsExhaustedError()}
		}
		return launchRejected
	}

	// Cancel deadlock timer while any turn is active
	r.mu.Lock()
	if r.flatlined {
		r.mu.Unlock()
		if cand.humanReq != nil {
			cand.humanReq.done <- humanPromptResp{err: fmt.Errorf("instance is flatlined")}
		}
		return launchRejected
	}
	if cand.humanReq != nil && cand.humanReq.cancelled {
		r.mu.Unlock()
		return launchRejected
	}
	if _, running := r.activeTurns[ag.ID]; running {
		r.mu.Unlock()
		return launchDeferred
	}
	if !r.hasConcurrentCapacityLocked() {
		r.mu.Unlock()
		return launchDeferred
	}
	if r.deadlockTimer != nil {
		r.deadlockTimer.Stop()
		r.deadlockTimer = nil
	}
	// Cancel any pending debounce for this agent
	if db, ok := r.debounces[ag.ID]; ok {
		db.timer.Stop()
		delete(r.debounces, ag.ID)
	}
	turnCtx, turnCancel := context.WithCancel(ctx)
	at := &activeTurnState{cancel: turnCancel}
	r.activeTurns[ag.ID] = at
	recoveryPrev := r.recoveryNotice[ag.ID]
	delete(r.recoveryNotice, ag.ID)
	r.mu.Unlock()

	// Determine inherited TTL, trigger seqs, and atomic wake commit params (P0-3)
	var trigSeqs []int64
	inheritedTTL := 0
	var maxEvSeq int64
	for _, ev := range cand.events {
		trigSeqs = append(trigSeqs, ev.Seq)
		if ev.GroundingTTL > inheritedTTL {
			inheritedTTL = ev.GroundingTTL
		}
		if ev.Seq > maxEvSeq {
			maxEvSeq = ev.Seq
		}
	}
	humanPromptText := ""
	if cand.humanReq != nil {
		humanPromptText = cand.humanReq.text
		inheritedTTL = r.cfg.Instance.MaxGroundingTTL
		if cand.humanReq.eventSeq > 0 {
			trigSeqs = append(trigSeqs, cand.humanReq.eventSeq)
			if cand.humanReq.eventSeq > maxEvSeq {
				maxEvSeq = cand.humanReq.eventSeq
			}
		}
	} else if cand.timeoutWait {
		if inheritedTTL == 0 && cand.armedTTL > 0 {
			inheritedTTL = cand.armedTTL - 1
		}
	} else if cand.wakeType == "await_triggered" && inheritedTTL == 0 {
		if cand.armedTTL > 0 {
			inheritedTTL = cand.armedTTL - 1
		}
	}

	trigBy := ""
	if cand.waitID != "" {
		if cand.timeoutWait {
			trigBy = `"timeout"`
		} else {
			b, _ := json.Marshal(trigSeqs)
			trigBy = string(b)
		}
	}
	var advWakeSeq int64
	if cand.wakeType == "subscription" && !ag.MaskNonIRQ && maxEvSeq > 0 {
		advWakeSeq = maxEvSeq
	}

	var gitStart *store.GitAnchor
	if r.gitSampler != nil {
		gitStart, _ = r.gitSampler(ctx, ag)
	}

	// Single atomic SQLite transaction: wait trigger + wake_delivered + cursor advance + pending turn row
	turn, err := r.store.CommitWakeTurn(ctx, store.WakeCommitParams{
		AgentID:        ag.ID,
		TriggerSeqs:    trigSeqs,
		InheritedTTL:   inheritedTTL,
		WakeType:       cand.wakeType,
		WaitID:         cand.waitID,
		TriggeredBy:    trigBy,
		AdvanceWakeSeq: advWakeSeq,
		ExpectedWatch:  cand.watch,
		ResetMask:      cand.timeoutWait,
		HumanPrompt:    humanPromptText,
		GitStart:       gitStart,
	})
	if err != nil {
		r.mu.Lock()
		if recoveryPrev != 0 {
			r.recoveryNotice[ag.ID] = recoveryPrev
		}
		delete(r.activeTurns, ag.ID)
		r.mu.Unlock()
		turnCancel()
		if cand.humanReq != nil {
			cand.humanReq.done <- humanPromptResp{err: err}
		}
		return launchRejected
	}

	r.runCommittedTurn(turnCtx, turnCancel, at, ag, turn, cand.events, recoveryPrev, cand.humanReq)
	return launchStarted
}

func (r *Reconciler) dispatchExistingTurn(ag store.Agent, turn *store.Turn, hreq *humanPromptReq) bool {
	ctx := r.baseCtx
	r.mu.Lock()
	if r.flatlined {
		r.mu.Unlock()
		return false
	}
	if _, running := r.activeTurns[ag.ID]; running {
		r.mu.Unlock()
		return false
	}
	if !r.hasConcurrentCapacityLocked() {
		r.mu.Unlock()
		return false
	}
	if r.deadlockTimer != nil {
		r.deadlockTimer.Stop()
		r.deadlockTimer = nil
	}
	if db, ok := r.debounces[ag.ID]; ok {
		db.timer.Stop()
		delete(r.debounces, ag.ID)
	}
	turnCtx, turnCancel := context.WithCancel(ctx)
	at := &activeTurnState{cancel: turnCancel}
	r.activeTurns[ag.ID] = at
	recoveryPrev := r.recoveryNotice[ag.ID]
	delete(r.recoveryNotice, ag.ID)
	r.mu.Unlock()

	evs, _ := r.store.GetEventsBySeqs(ctx, turn.TriggerSeqs)
	r.runCommittedTurn(turnCtx, turnCancel, at, ag, turn, evs, recoveryPrev, hreq)
	return true
}

func (r *Reconciler) runCommittedTurn(
	turnCtx context.Context,
	turnCancel context.CancelFunc,
	at *activeTurnState,
	ag store.Agent,
	turn *store.Turn,
	events []store.Event,
	recoveryPrev int64,
	hreq *humanPromptReq,
) {
	ctx := r.baseCtx
	seqNow, _ := r.store.LatestSeq(ctx)
	gitStart := turn.GitStart
	if gitStart == nil && r.gitSampler != nil {
		gitStart, _ = r.gitSampler(ctx, ag)
	}
	if err := r.store.MarkTurnRunning(ctx, turn.ID, gitStart); err != nil {
		// A pending row is eligible for retry on the next reconciliation.
		turnCancel()
		r.mu.Lock()
		delete(r.activeTurns, ag.ID)
		if recoveryPrev != 0 {
			r.recoveryNotice[ag.ID] = recoveryPrev
		}
		r.mu.Unlock()
		if hreq != nil {
			hreq.done <- humanPromptResp{err: fmt.Errorf("turn %d pending, dispatch deferred: %w", turn.ID, err)}
		}
		return
	}

	r.mu.Lock()
	at.turnID = turn.ID
	at.startSeq = seqNow
	at.ttl = turn.InheritedTTL
	r.mu.Unlock()

	_ = r.store.UpdateAgentState(ctx, ag.ID, "running")
	r.publishState(ag.ID, "running", turn.ID, ag.ContextTokensEst)

	activeObls := r.activeObligationsFor(ctx, ag.ID)
	activeLeases, _ := r.store.ListActiveLeases(ctx, ag.ID)
	unreadPassive, _ := r.store.CountUnreadInbox(ctx, ag.ID)

	instructions := ""
	if ac, ok := r.cfg.Agents[ag.ID]; ok {
		instructions = ac.Instructions
	}
	humanPromptText := turn.HumanPrompt
	var onUpdate func(any)
	if hreq != nil {
		humanPromptText = hreq.text
		onUpdate = hreq.onUpdate
	}
	wakeType := turn.WakeType
	if wakeType == "" {
		wakeType = "subscription"
	}

	turnNumber := ag.TurnsUsed + 1
	prompt := renderKernelFrame(frameData{
		Agent:            ag,
		Instructions:     instructions,
		TurnNumber:       turnNumber,
		SeqNow:           seqNow,
		InheritedTTL:     turn.InheritedTTL,
		MaxTTL:           r.cfg.Instance.MaxGroundingTTL,
		Git:              gitStart,
		WakeType:         wakeType,
		WaitID:           turn.WaitID,
		Events:           events,
		HumanPrompt:      humanPromptText,
		ActiveObls:       activeObls,
		ActiveLeases:     activeLeases,
		UnreadPassive:    unreadPassive,
		RecoveryFromTurn: recoveryPrev,
		NeedsOrientation: recoveryPrev > 0,
	})

	var transcriptOnce sync.Once
	reportTranscriptErr := func(err error) {
		if err == nil {
			return
		}
		transcriptOnce.Do(func() {
			ReportTranscriptFailure(ag.ID, turn.ID, err)
		})
	}
	if _, err := r.store.AppendTranscript(ctx, store.TranscriptItem{
		TurnID:      turn.ID,
		AgentID:     ag.ID,
		ItemSeq:     0,
		Kind:        "kernel_frame",
		ContentText: prompt,
	}); err != nil {
		reportTranscriptErr(err)
	}
	if humanPromptText != "" {
		if _, err := r.store.AppendTranscript(ctx, store.TranscriptItem{
			TurnID:      turn.ID,
			AgentID:     ag.ID,
			ItemSeq:     1,
			Kind:        "user_text",
			ContentText: humanPromptText,
		}); err != nil {
			reportTranscriptErr(err)
		}
	}

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer turnCancel()

		var out *TurnOutput
		var runErr error
		if r.runner != nil {
			out, runErr = r.runner.RunTurn(turnCtx, TurnInput{
				TurnID:            turn.ID,
				AgentID:           ag.ID,
				TurnNumber:        turnNumber,
				StartSeq:          seqNow,
				TriggerSeqs:       turn.TriggerSeqs,
				InheritedTTL:      turn.InheritedTTL,
				Prompt:            prompt,
				OnUpdate:          onUpdate,
				OnTranscriptError: reportTranscriptErr,
			})
		} else {
			out = &TurnOutput{StopReason: "end_turn"}
		}
		if out == nil {
			out = &TurnOutput{TurnID: turn.ID, AgentID: ag.ID}
		}
		out.TurnID = turn.ID
		out.AgentID = ag.ID
		if runErr != nil && out.StopReason == "" {
			if turnCtx.Err() != nil {
				out.StopReason = "cancelled"
			} else {
				out.StopReason = "error"
			}
		}
		if out.StopReason == "" {
			out.StopReason = "end_turn"
		}

		// OnTurnEnd: sample git, record turn end, RAII release turn leases, publish turn_done, re-reconcile
		endCtx := context.Background()
		var gitEnd *store.GitAnchor
		if r.gitSampler != nil {
			gitEnd, _ = r.gitSampler(endCtx, ag)
		}
		_ = r.store.EndTurn(endCtx, turn.ID, gitEnd, out.InputTokens, out.CachedTokens, out.OutputTokens, out.StopReason)
		estTok := out.InputTokens + out.OutputTokens
		_ = r.store.AdjustAgentTurns(endCtx, ag.ID, 1, 0, &estTok)
		_, _ = r.store.ReleaseTurnLeases(endCtx, ag.ID)

		// Refresh agent to check state (could have transitioned to fault or hit max_turns)
		nextState := "idle"
		exhausted := false
		var latestAg *store.Agent
		if latest, err := r.store.GetAgent(endCtx, ag.ID); err == nil {
			latestAg = latest
			if latest.State == "fault" || latest.State == "stopped" {
				nextState = latest.State
			} else if latest.TurnsUsed >= latest.MaxTurns {
				nextState = "stopped"
				exhausted = true
			}
		}
		_ = r.store.UpdateAgentState(endCtx, ag.ID, nextState)
		r.publishState(ag.ID, nextState, turn.ID, estTok)
		if exhausted && latestAg != nil {
			_ = r.store.CancelWaitsForAgent(endCtx, ag.ID)
			r.mu.Lock()
			cb := r.onAgentExpired
			r.mu.Unlock()
			if cb != nil {
				cb(endCtx, *latestAg)
			}
		}

		donePayload, _ := json.Marshal(map[string]any{
			"turn_id":     turn.ID,
			"stop_reason": out.StopReason,
			"git_anchor":  gitEnd,
		})
		ttl0 := 0
		_, _ = r.hub.Ingress(endCtx, hub.IngressRequest{
			Topic:           "sys/agent/" + ag.ID + "/turn_done",
			Sender:          "sys:kernel",
			CausationTurnID: &turn.ID,
			GroundingTTL:    &ttl0,
			GitAnchor:       gitEnd,
			PayloadJSON:     string(donePayload),
		})

		r.mu.Lock()
		delete(r.activeTurns, ag.ID)
		r.mu.Unlock()

		if hreq != nil {
			hreq.done <- humanPromptResp{out: out, err: runErr}
		}

		// Critical: immediately re-run Reconcile() to catch level-triggered events arriving mid-turn!
		r.TriggerReconcile()
	}()
}

func (r *Reconciler) activeObligationsFor(ctx context.Context, agentID string) []store.Obligation {
	all, err := r.store.ListObligations(ctx, "", "")
	if err != nil {
		return nil
	}
	var out []store.Obligation
	for _, o := range all {
		if (o.Status == "open" || o.Status == "claimed") && (o.Assignee == agentID || o.Issuer == agentID) {
			out = append(out, o)
		}
	}
	return out
}

func (r *Reconciler) publishState(agentID, state string, turnID int64, ctxTokens int) {
	b, _ := json.Marshal(map[string]any{
		"agent":              agentID,
		"state":              state,
		"turn_id":            turnID,
		"context_tokens_est": ctxTokens,
	})
	_ = r.hub.PublishStateRetained(agentID, b)
}

func (r *Reconciler) checkDeadlock(ctx context.Context, anyRunning bool) {
	r.mu.Lock()
	pendingDebounces := len(r.debounces)
	pendingHumans := len(r.humanQueue)
	activeCount := len(r.activeTurns)
	flat := r.flatlined
	r.mu.Unlock()

	if flat || anyRunning || activeCount > 0 || pendingDebounces > 0 || pendingHumans > 0 {
		r.cancelDeadlockTimer()
		return
	}

	ids, _, total, err := r.store.DeadlockCandidates(ctx)
	if err != nil || total == 0 {
		r.cancelDeadlockTimer()
		r.mu.Lock()
		r.deadlockAlertedSig = ""
		r.mu.Unlock()
		return
	}
	if len(ids) == 0 {
		r.cancelDeadlockTimer()
		return
	}

	sig := strings.Join(ids, ",")
	r.mu.Lock()
	if r.deadlockAlertedSig == sig || r.deadlockTimer != nil {
		r.mu.Unlock()
		return
	}
	delay := r.deadlockDelay
	r.deadlockTimer = time.AfterFunc(delay, func() {
		r.confirmAndEmitDeadlock(sig, ids)
	})
	r.mu.Unlock()
}

func (r *Reconciler) cancelDeadlockTimer() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deadlockTimer != nil {
		r.deadlockTimer.Stop()
		r.deadlockTimer = nil
	}
}

func (r *Reconciler) confirmAndEmitDeadlock(sig string, ids []string) {
	ctx := r.baseCtx
	if ctx == nil || ctx.Err() != nil {
		return
	}

	r.mu.Lock()
	r.deadlockTimer = nil
	if r.flatlined || len(r.activeTurns) > 0 || len(r.debounces) > 0 || len(r.humanQueue) > 0 || r.deadlockAlertedSig == sig {
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	curIDs, hasWaits, total, err := r.store.DeadlockCandidates(ctx)
	if err != nil || total == 0 || len(curIDs) == 0 || strings.Join(curIDs, ",") != sig {
		return
	}

	r.mu.Lock()
	r.deadlockAlertedSig = sig
	r.mu.Unlock()

	masterID := ""
	if lease, err := r.store.GetLease(ctx, "role/master"); err == nil {
		masterID = lease.Holder
	}

	payload, _ := json.Marshal(map[string]any{
		"reason":             "quiescent_deadlock",
		"orphan_obligations": ids,
	})
	ttl := 2
	if hasWaits {
		ttl = 0
	}
	_, _ = r.hub.Ingress(ctx, hub.IngressRequest{
		Topic:           "irq/critical/quiescent_deadlock",
		EffectiveTarget: masterID,
		Sender:          "sys:kernel",
		GroundingTTL:    &ttl,
		PayloadJSON:     string(payload),
	})
}
