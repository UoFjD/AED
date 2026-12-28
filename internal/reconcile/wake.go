package reconcile

import (
	"context"
	"encoding/json"
	"sort"
	"strings"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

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
