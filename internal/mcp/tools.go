package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/xid"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/gitutil"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

const maxEmitPayloadBytes = 32 * 1024

func (s *Server) currentTurnTTLAndID(agentID string) (turnID *int64, nextTTL int, startSeq int64) {
	if s.tc != nil {
		if tid, sseq, ttl, ok := s.tc.ActiveTurn(agentID); ok {
			nt := ttl - 1
			if nt < 0 {
				nt = 0
			}
			return &tid, nt, sseq
		}
	}
	return nil, 0, 0
}

type emitParams struct {
	Topic         string          `json:"topic"`
	Payload       json.RawMessage `json:"payload"`
	FenceResource string          `json:"fence_resource"`
	FenceEpoch    *int64          `json:"fence_epoch"`
	ReplyTo       string          `json:"reply_to"`
}

func (s *Server) emitIngressRequest(ag *store.Agent, in emitParams) (hub.IngressRequest, error) {
	if in.Topic == "" {
		return hub.IngressRequest{}, fmt.Errorf("[EINVAL] topic is required")
	}
	if in.Topic == "sys" || strings.HasPrefix(in.Topic, "sys/") {
		return hub.IngressRequest{}, fmt.Errorf("[EPERM] agents cannot emit to sys/#")
	}
	if !config.HasCapability(ag.Capabilities, "emit:"+in.Topic) {
		return hub.IngressRequest{}, fmt.Errorf("[EPERM] agent %q lacks emit capability for %q", ag.ID, in.Topic)
	}
	if len(in.Payload) == 0 {
		return hub.IngressRequest{}, fmt.Errorf("[EINVAL] payload is required")
	}
	if len(in.Payload) > maxEmitPayloadBytes {
		return hub.IngressRequest{}, fmt.Errorf("[EINVAL] payload too large (%d bytes > 32KiB); write heavy data to a file or slot", len(in.Payload))
	}

	turnID, nextTTL, _ := s.currentTurnTTLAndID(ag.ID)
	return hub.IngressRequest{
		Topic:           in.Topic,
		Sender:          "agent:" + ag.ID,
		CallerAgentID:   ag.ID,
		CausationTurnID: turnID,
		GroundingTTL:    &nextTTL,
		FenceResource:   in.FenceResource,
		FenceEpoch:      in.FenceEpoch,
		ReplyTo:         in.ReplyTo,
		PayloadJSON:     string(in.Payload),
	}, nil
}

func (s *Server) execEmit(ctx context.Context, ag *store.Agent, in emitParams) (int64, int, error) {
	req, err := s.emitIngressRequest(ag, in)
	if err != nil {
		return 0, 0, err
	}
	res, err := s.hub.Ingress(ctx, req)
	if err != nil {
		return 0, 0, err
	}
	return res.Event.Seq, res.Event.GroundingTTL, nil
}

func (s *Server) toolEmit(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in emitParams
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	seq, ttl, err := s.execEmit(ctx, ag, in)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"seq": seq,
		"ttl": ttl,
	}, nil
}

func (s *Server) toolWatch(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		Subscribe   []config.SubscriptionConfig `json:"subscribe"`
		Unsubscribe []string                    `json:"unsubscribe"`
		MaskNonIRQ  *bool                       `json:"mask_non_irq"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	for _, sub := range in.Subscribe {
		if sub.Filter == "" {
			return nil, fmt.Errorf("[EINVAL] empty subscription filter")
		}
		if !config.HasCapability(ag.Capabilities, "sub:"+sub.Filter) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks sub capability for %q", ag.ID, sub.Filter)
		}
		if sub.Wake && !config.HasCapability(ag.Capabilities, "wake:"+sub.Filter) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks wake capability for %q", ag.ID, sub.Filter)
		}
	}

	if err := s.store.ApplyWatch(ctx, ag.ID, in.Subscribe, in.Unsubscribe, in.MaskNonIRQ); err != nil {
		return nil, err
	}
	maskVal := ag.MaskNonIRQ
	if in.MaskNonIRQ != nil {
		maskVal = *in.MaskNonIRQ
		if !maskVal && s.tc != nil {
			s.tc.TriggerReconcile()
		}
	}

	subs, err := s.store.ListSubscriptions(ctx, ag.ID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"subscriptions": subs,
		"mask_non_irq":  maskVal,
	}, nil
}

func (s *Server) toolAwait(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		AnyTopics   []string    `json:"any_topics"`
		AllTopics   []string    `json:"all_topics"`
		Obligations []string    `json:"obligations"`
		SinceSeq    *int64      `json:"since_seq"`
		TimeoutSec  int         `json:"timeout_sec"`
		Emit        *emitParams `json:"emit"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	if in.TimeoutSec <= 0 || in.TimeoutSec > 86400 {
		return nil, fmt.Errorf("[EINVAL] timeout_sec must be between 1 and 86400")
	}
	if len(in.AnyTopics) == 0 && len(in.AllTopics) == 0 && len(in.Obligations) == 0 {
		return nil, fmt.Errorf("[EINVAL] at least one of any_topics, all_topics, or obligations is required")
	}
	for _, f := range append(append([]string{}, in.AnyTopics...), in.AllTopics...) {
		if !config.HasCapability(ag.Capabilities, "sub:"+f) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks sub capability for %q", ag.ID, f)
		}
	}

	var armedAt int64
	var armedTTL int
	var hasTurn bool
	if s.tc != nil {
		_, startSeq, curTTL, ok := s.tc.ActiveTurn(ag.ID)
		if ok {
			hasTurn = true
			armedAt = startSeq
			armedTTL = curTTL
		}
	}

	dl := time.Now().Add(time.Duration(in.TimeoutSec) * time.Second).UnixMilli()
	waitID := "w_" + xid.New().String()
	wait := store.Wait{
		ID:            waitID,
		AgentID:       ag.ID,
		ArmedAtSeq:    armedAt,
		ArmedTTL:      armedTTL,
		AnyFilters:    in.AnyTopics,
		AllFilters:    in.AllTopics,
		ObligationIDs: in.Obligations,
		DeadlineMS:    &dl,
		Status:        "armed",
	}

	var emittedSeq int64
	var emittedTTL int
	if in.Emit != nil {
		req, err := s.emitIngressRequest(ag, *in.Emit)
		if err != nil {
			return nil, err
		}
		var armedAtOverride *int64
		if in.SinceSeq != nil {
			armedAtOverride = in.SinceSeq
		}
		res, err := s.hub.IngressAndArmWait(ctx, req, wait, armedAtOverride)
		if err != nil {
			return nil, err
		}
		emittedSeq = res.Event.Seq
		emittedTTL = res.Event.GroundingTTL
		if armedAtOverride != nil {
			armedAt = *armedAtOverride
		} else {
			armedAt = emittedSeq
		}
	} else {
		if in.SinceSeq != nil {
			armedAt = *in.SinceSeq
		} else if !hasTurn {
			armedAt, _ = s.store.LatestSeq(ctx)
		}
		wait.ArmedAtSeq = armedAt
		if err := s.store.CreateWait(ctx, wait); err != nil {
			return nil, err
		}
	}

	if s.tc != nil {
		s.tc.TriggerReconcile()
	}
	out := map[string]any{
		"wait_id":      waitID,
		"armed_at_seq": armedAt,
		"note":         "Finish your current turn cleanly; kernel will wake you when predicate holds.",
	}
	if in.Emit != nil {
		out["emitted_seq"] = emittedSeq
		out["emitted_ttl"] = emittedTTL
	}
	return out, nil
}

func (s *Server) toolSlot(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		Key             string          `json:"key"`
		ExpectedVersion int             `json:"expected_version"`
		Value           json.RawMessage `json:"value"`
		Summary         string          `json:"summary"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	if in.Key == "" || strings.TrimSpace(in.Summary) == "" || len(in.Value) == 0 {
		return nil, fmt.Errorf("[EINVAL] key, summary, and value are required")
	}
	if !config.HasCapability(ag.Capabilities, "slot:write:"+in.Key) {
		return nil, fmt.Errorf("[EPERM] agent %q lacks slot:write capability for %q", ag.ID, in.Key)
	}

	turnID, nextTTL, _ := s.currentTurnTTLAndID(ag.ID)
	sl, diff, err := s.store.UpsertSlotCAS(ctx, in.Key, in.ExpectedVersion, string(in.Value), in.Summary, "agent:"+ag.ID, turnID)
	if errors.Is(err, store.ErrCASConflict) {
		curJSON, _ := json.Marshal(sl)
		return nil, fmt.Errorf("[ECAS_CONFLICT] slot %q expected_version=%d conflict; current=%s", in.Key, in.ExpectedVersion, string(curJSON))
	}
	if err != nil {
		return nil, err
	}

	// Publish retained snapshot to sys/slot/<key> & event to bus/slot/<key>/updated
	snapBytes, _ := json.Marshal(sl)
	_ = s.hub.PublishRetained("sys/slot/"+sl.Key, snapBytes)

	evPayload, _ := json.Marshal(map[string]any{
		"key":        sl.Key,
		"version":    sl.Version,
		"summary":    sl.Summary,
		"updated_by": sl.UpdatedBy,
		"diff":       diff,
	})
	_, _ = s.hub.Ingress(ctx, hub.IngressRequest{
		Topic:           "bus/slot/" + sl.Key + "/updated",
		Sender:          "agent:" + ag.ID,
		CallerAgentID:   ag.ID,
		CausationTurnID: turnID,
		GroundingTTL:    &nextTTL,
		PayloadJSON:     string(evPayload),
	})

	return map[string]any{
		"key":     sl.Key,
		"version": sl.Version,
		"diff":    diff,
	}, nil
}

func (s *Server) toolObligation(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		Action          string          `json:"action"`
		ID              string          `json:"id"`
		ParentID        string          `json:"parent_id"`
		Assignee        string          `json:"assignee"`
		Title           string          `json:"title"`
		Spec            json.RawMessage `json:"spec"`
		RequireCleanGit *bool           `json:"require_clean_git"`
		Result          json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	switch in.Action {
	case "open", "claim", "resolve", "block", "cancel":
	default:
		return nil, fmt.Errorf("[EINVAL] invalid obligation action %q", in.Action)
	}
	if !config.HasCapability(ag.Capabilities, "obligation:"+in.Action) {
		return nil, fmt.Errorf("[EPERM] agent %q lacks obligation:%s capability", ag.ID, in.Action)
	}

	turnID, nextTTL, _ := s.currentTurnTTLAndID(ag.ID)

	if in.Action == "open" {
		if in.Assignee == "" || in.Title == "" {
			return nil, fmt.Errorf("[EINVAL] open requires assignee and title")
		}
		reqClean := true
		if in.RequireCleanGit != nil {
			reqClean = *in.RequireCleanGit
		}
		specStr := "{}"
		if len(in.Spec) > 0 {
			specStr = string(in.Spec)
		}
		id := "obl_" + xid.New().String()
		effTarget := ""
		if !strings.HasPrefix(in.Assignee, "ext:") {
			effTarget = in.Assignee
		}

		// Persist obligation row BEFORE broadcasting event so woken consumers never race a missing row.
		seqHint, _ := s.store.LatestSeq(ctx)
		if err := s.store.OpenObligation(ctx, store.Obligation{
			ID:              id,
			ParentID:        in.ParentID,
			Issuer:          ag.ID,
			Assignee:        in.Assignee,
			Title:           in.Title,
			SpecJSON:        specStr,
			RequireCleanGit: reqClean,
			Status:          "open",
			CreatedSeq:      seqHint + 1,
			UpdatedSeq:      seqHint + 1,
		}); err != nil {
			return nil, err
		}

		openPayload := map[string]any{
			"id":                id,
			"action":            "open",
			"issuer":            ag.ID,
			"assignee":          in.Assignee,
			"title":             in.Title,
			"require_clean_git": reqClean,
		}
		if len(specStr) > 0 && specStr != "{}" {
			if len(specStr) <= 4096 {
				openPayload["spec"] = json.RawMessage(specStr)
			} else {
				openPayload["spec_truncated"] = true
				openPayload["inspect_uri"] = "aed://obligation/" + id
			}
		}
		evPayload, _ := json.Marshal(openPayload)
		res, err := s.hub.Ingress(ctx, hub.IngressRequest{
			Topic:           "sys/obligation/" + id,
			EffectiveTarget: effTarget,
			Sender:          "agent:" + ag.ID,
			CallerAgentID:   ag.ID,
			CausationTurnID: turnID,
			GroundingTTL:    &nextTTL,
			PayloadJSON:     string(evPayload),
		})
		if err != nil {
			return nil, err
		}
		// If assigned to an external worker group, also publish to bus/obligation/ext/<group>
		if strings.HasPrefix(in.Assignee, "ext:") {
			grp := strings.TrimPrefix(in.Assignee, "ext:")
			extPayload, _ := json.Marshal(map[string]any{
				"id":     id,
				"issuer": ag.ID,
				"title":  in.Title,
				"spec":   json.RawMessage(specStr),
			})
			_, _ = s.hub.Ingress(ctx, hub.IngressRequest{
				Topic:           "bus/obligation/ext/" + grp,
				Sender:          "agent:" + ag.ID,
				CallerAgentID:   ag.ID,
				CausationTurnID: turnID,
				GroundingTTL:    &nextTTL,
				PayloadJSON:     string(extPayload),
			})
		}
		return map[string]any{"id": id, "status": "open", "seq": res.Event.Seq}, nil
	}

	if in.ID == "" {
		return nil, fmt.Errorf("[EINVAL] id is required for %s", in.Action)
	}
	obl, err := s.store.GetObligation(ctx, in.ID)
	if err != nil {
		return nil, fmt.Errorf("[EINVAL] obligation %q not found", in.ID)
	}

	var newStatus string
	var resolvedGit *store.GitAnchor
	var resStr string
	if trimmed := strings.TrimSpace(string(in.Result)); trimmed != "" && trimmed != "null" {
		var plain string
		if err := json.Unmarshal(in.Result, &plain); err == nil {
			if strings.TrimSpace(plain) != "" {
				b, _ := json.Marshal(map[string]any{"summary": plain})
				resStr = string(b)
			}
		} else {
			resStr = trimmed
		}
	}

	switch in.Action {
	case "claim":
		if obl.Assignee != ag.ID {
			return nil, fmt.Errorf("[EPERM] only assignee %q can claim obligation %q", obl.Assignee, obl.ID)
		}
		if obl.Status != "open" {
			return nil, fmt.Errorf("[EINVAL] cannot claim obligation in status %q", obl.Status)
		}
		newStatus = "claimed"
	case "resolve":
		if obl.Assignee != ag.ID {
			return nil, fmt.Errorf("[EPERM] only assignee %q can resolve obligation %q", obl.Assignee, obl.ID)
		}
		if obl.Status != "open" && obl.Status != "claimed" {
			return nil, fmt.Errorf("[EINVAL] cannot resolve obligation in status %q", obl.Status)
		}
		if resStr == "" {
			return nil, fmt.Errorf("[EINVAL] resolve requires result")
		}
		if obl.RequireCleanGit {
			var sshArgs []string
			if ac, ok := s.cfg.Agents[ag.ID]; ok {
				sshArgs = ac.SSHArgs
			}
			dirty, err := gitutil.CheckClean(ctx, ag.Host, ag.WorktreePath, sshArgs)
			if err != nil {
				return nil, fmt.Errorf("[EDIRTY_WORKTREE] failed to inspect git status in %s: %v", ag.WorktreePath, err)
			}
			if len(dirty) > 0 {
				return nil, fmt.Errorf("[EDIRTY_WORKTREE] uncommitted or untracked files in %s (%s); git add & commit first",
					ag.WorktreePath, strings.Join(dirty, ", "))
			}
			resolvedGit, err = gitutil.SampleAnchor(ctx, ag.Host, ag.WorktreePath, sshArgs)
			if err != nil {
				return nil, fmt.Errorf("[EGIT_ANCHOR] cannot sample anchor: %w", err)
			}
			if resolvedGit.HeadSHA == "" || resolvedGit.DirtyCount != 0 {
				return nil, fmt.Errorf("[EDIRTY_WORKTREE] clean Git anchor required")
			}
		}
		newStatus = "resolved"
	case "block":
		if obl.Assignee != ag.ID {
			return nil, fmt.Errorf("[EPERM] only assignee %q can block obligation %q", obl.Assignee, obl.ID)
		}
		if obl.Status != "open" && obl.Status != "claimed" {
			return nil, fmt.Errorf("[EINVAL] cannot block obligation in status %q", obl.Status)
		}
		if resStr == "" {
			return nil, fmt.Errorf("[EINVAL] block requires result")
		}
		newStatus = "blocked"
	case "cancel":
		isMaster := false
		if ml, err := s.store.GetLease(ctx, "role/master"); err == nil && ml.Holder == ag.ID {
			isMaster = true
		}
		if obl.Issuer != ag.ID && !isMaster {
			return nil, fmt.Errorf("[EPERM] only issuer %q or current master can cancel obligation %q", obl.Issuer, obl.ID)
		}
		if obl.Status != "open" && obl.Status != "claimed" {
			return nil, fmt.Errorf("[EINVAL] cannot cancel obligation in terminal status %q", obl.Status)
		}
		newStatus = "cancelled"
	}

	effTarget := ""
	if newStatus == "resolved" || newStatus == "blocked" || newStatus == "cancelled" {
		effTarget = obl.Issuer
	}

	// Persist transition BEFORE calling hub.Ingress so Reconcile / aed_await sees committed terminal status!
	seqHint, _ := s.store.LatestSeq(ctx)
	updated, err := s.store.TransitionObligation(ctx, obl.ID, newStatus, resStr, resolvedGit, seqHint+1)
	if err != nil {
		return nil, err
	}

	evPayload, _ := json.Marshal(map[string]any{
		"id":           obl.ID,
		"action":       in.Action,
		"status":       newStatus,
		"actor":        ag.ID,
		"issuer":       obl.Issuer,
		"assignee":     obl.Assignee,
		"result":       json.RawMessage(fallbackJSON(resStr)),
		"resolved_git": resolvedGit,
	})
	_, err = s.hub.Ingress(ctx, hub.IngressRequest{
		Topic:           "sys/obligation/" + obl.ID,
		EffectiveTarget: effTarget,
		Sender:          "agent:" + ag.ID,
		CallerAgentID:   ag.ID,
		CausationTurnID: turnID,
		GroundingTTL:    &nextTTL,
		GitAnchor:       resolvedGit,
		PayloadJSON:     string(evPayload),
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func fallbackJSON(s string) string {
	if s == "" {
		return "null"
	}
	return s
}

func (s *Server) toolLease(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		Action      string          `json:"action"`
		Resource    string          `json:"resource"`
		Scope       json.RawMessage `json:"scope"`
		TargetAgent string          `json:"target_agent"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	if in.Resource == "" {
		return nil, fmt.Errorf("[EINVAL] resource is required")
	}

	switch in.Action {
	case "acquire":
		if in.Resource == "role/master" {
			return nil, fmt.Errorf("[EPERM] cannot acquire role/master directly; use transfer or aed master set")
		}
		if !config.HasCapability(ag.Capabilities, "lease:"+in.Resource) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks lease capability for %q", ag.ID, in.Resource)
		}
		scope := "ttl"
		ttlSec := s.cfg.Instance.DefaultLeaseTTLSec
		var boundTurn *int64
		if len(in.Scope) > 0 {
			var strScope string
			var numScope int
			if err := json.Unmarshal(in.Scope, &strScope); err == nil && strScope == "turn" {
				scope = "turn"
				ttlSec = 0
				tid, _, _ := s.currentTurnTTLAndID(ag.ID)
				if tid == nil || *tid <= 0 {
					return nil, fmt.Errorf("[EINVAL] turn lease requires an active turn")
				}
				boundTurn = tid
			} else if err := json.Unmarshal(in.Scope, &numScope); err == nil && numScope > 0 {
				scope = "ttl"
				ttlSec = numScope
				if s.cfg.Instance.DefaultLeaseTTLSec > 0 && ttlSec > s.cfg.Instance.DefaultLeaseTTLSec {
					ttlSec = s.cfg.Instance.DefaultLeaseTTLSec
				}
			} else {
				return nil, fmt.Errorf("[EINVAL] scope must be \"turn\" or a positive integer number of seconds")
			}
		}
		lease, granted, err := s.store.AcquireLease(ctx, in.Resource, ag.ID, scope, boundTurn, ttlSec, time.Now().UnixMilli())
		if err != nil {
			return nil, err
		}
		if !granted {
			return map[string]any{
				"granted":        false,
				"current_holder": lease.Holder,
				"epoch":          lease.Epoch,
				"expires_at":     lease.ExpiresAt,
			}, nil
		}
		return map[string]any{
			"granted":    true,
			"resource":   lease.Resource,
			"epoch":      lease.Epoch,
			"scope":      lease.Scope,
			"expires_at": lease.ExpiresAt,
		}, nil

	case "release":
		if in.Resource == "role/master" {
			return nil, fmt.Errorf("[EPERM] cannot release role/master directly; use transfer or aed master set")
		}
		if !config.HasCapability(ag.Capabilities, "lease:"+in.Resource) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks lease capability for %q", ag.ID, in.Resource)
		}
		if err := s.store.ReleaseLease(ctx, in.Resource, ag.ID); err != nil {
			if errors.Is(err, store.ErrStaleLease) {
				return nil, fmt.Errorf("[ESTALE] agent %q does not hold lease %q", ag.ID, in.Resource)
			}
			return nil, err
		}
		return map[string]any{"released": true, "resource": in.Resource}, nil

	case "transfer":
		if in.TargetAgent == "" {
			return nil, fmt.Errorf("[EINVAL] target_agent is required for transfer")
		}
		if in.Resource == "role/master" && !s.cfg.Instance.AllowAgentMasterTransfer {
			return nil, fmt.Errorf("[EPERM] agent-initiated role/master transfer is disabled; use 'aed master set' or enable instance.allow_agent_master_transfer")
		}
		if !config.HasCapability(ag.Capabilities, "lease:"+in.Resource) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks lease capability for %q", ag.ID, in.Resource)
		}
		if _, err := s.store.GetAgent(ctx, in.TargetAgent); err != nil {
			return nil, fmt.Errorf("[EINVAL] target_agent %q does not exist", in.TargetAgent)
		}
		lease, err := s.store.TransferLease(ctx, in.Resource, ag.ID, in.TargetAgent)
		if err != nil {
			if errors.Is(err, store.ErrStaleLease) {
				return nil, fmt.Errorf("[ESTALE] agent %q does not hold lease %q", ag.ID, in.Resource)
			}
			return nil, err
		}
		if in.Resource == "role/master" {
			snap, _ := json.Marshal(map[string]any{"holder": lease.Holder, "epoch": lease.Epoch})
			_ = s.hub.PublishRetained("sys/instance/master", snap)
		}
		return map[string]any{
			"transferred": true,
			"resource":    lease.Resource,
			"holder":      lease.Holder,
			"epoch":       lease.Epoch,
		}, nil

	default:
		return nil, fmt.Errorf("[EINVAL] invalid lease action %q", in.Action)
	}
}

func (s *Server) toolSpawn(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	allowed, forkOnly, maxChildren := config.ParseSpawnCap(ag.Capabilities)
	if !allowed {
		return nil, fmt.Errorf("[EPERM] agent %q is not authorized to spawn", ag.ID)
	}
	var req SpawnRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	if req.Name == "" || strings.ContainsAny(req.Name, "/\\ .:@") {
		return nil, fmt.Errorf("[EINVAL] invalid child agent name %q", req.Name)
	}
	if req.Worktree == "" {
		req.Worktree = "isolated"
	}
	if req.Worktree != "shared" && req.Worktree != "isolated" {
		return nil, fmt.Errorf("[EINVAL] worktree must be shared or isolated")
	}
	if req.Mode != "fork_self" {
		if forkOnly {
			return nil, fmt.Errorf("[EPERM] agent %q has fork_only spawn capability", ag.ID)
		}
		if _, ok := s.cfg.Presets[req.Mode]; !ok {
			return nil, fmt.Errorf("[EINVAL] mode %q is neither fork_self nor an allowlisted preset in aed.toml", req.Mode)
		}
	}
	if err := config.CapabilitiesSubset(ag.Capabilities, req.Capabilities); err != nil {
		return nil, err
	}

	// Concurrency slot quota (max_children) including slots already delegated to active children
	activeChildren, err := s.store.ListActiveChildren(ctx, ag.ID)
	if err != nil {
		return nil, err
	}
	usedSlots := 0
	for _, ch := range activeChildren {
		usedSlots++
		if _, _, chSub := config.ParseSpawnCap(ch.Capabilities); chSub > 0 {
			usedSlots += chSub
		}
	}
	_, _, childSubSlots := config.ParseSpawnCap(req.Capabilities)
	if usedSlots+1+childSubSlots > maxChildren {
		return nil, fmt.Errorf("[EQUOTA] spawning %q exceeds max_children=%d (used_slots=%d, requested=%d)",
			req.Name, maxChildren, usedSlots, 1+childSubSlots)
	}

	// Atomic turn quota allocation from parent's remaining budget
	if req.MaxTurns <= 0 {
		return nil, fmt.Errorf("[EINVAL] max_turns must be positive")
	}
	if s.spawner == nil {
		return nil, fmt.Errorf("[EINVAL] spawner unavailable")
	}

	if err := s.store.AllocateTurns(ctx, ag.ID, req.MaxTurns); err != nil {
		return nil, err
	}
	res, err := s.spawner.Spawn(ctx, ag.ID, req)
	if err != nil {
		_ = s.store.AdjustAgentTurns(ctx, ag.ID, 0, req.MaxTurns, nil)
		return nil, err
	}

	if req.InitialPrompt != "" {
		turnID, nextTTL, _ := s.currentTurnTTLAndID(ag.ID)
		payload, _ := json.Marshal(map[string]string{"prompt": req.InitialPrompt})
		_, _ = s.hub.Ingress(ctx, hub.IngressRequest{
			Topic:           "inbox/" + res.AgentID,
			EffectiveTarget: res.AgentID,
			Sender:          "agent:" + ag.ID,
			CallerAgentID:   ag.ID,
			CausationTurnID: turnID,
			GroundingTTL:    &nextTTL,
			PayloadJSON:     string(payload),
		})
	}
	return res, nil
}
