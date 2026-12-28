package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

const (
	transcriptDefaultMaxBytes          = 8192
	transcriptTextPreviewBytes         = 512
	transcriptToolNamePreviewBytes     = 64
	transcriptTurnMetadataPreviewBytes = 256
	transcriptTurnPreviewMaxBytes      = 4096
	transcriptTriggerSeqPreview        = 32
)

func (s *Server) toolInspect(ctx context.Context, ag *store.Agent, raw json.RawMessage) (any, error) {
	var in struct {
		URI      string `json:"uri"`
		Query    string `json:"query"`
		SinceSeq int64  `json:"since_seq"`
		Limit    int    `json:"limit"`
		Ack      *bool  `json:"ack"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("[EINVAL] invalid arguments: %v", err)
	}
	if !strings.HasPrefix(in.URI, "aed://") {
		return nil, fmt.Errorf("[EINVAL] uri must start with aed://")
	}
	if in.Limit <= 0 {
		in.Limit = 50
	}
	if in.Limit > 200 {
		in.Limit = 200
	}

	// Split query string manually so MQTT '#' in bus filters isn't eaten as URL fragment
	uriBody := strings.TrimPrefix(in.URI, "aed://")
	var qvals url.Values
	if qIdx := strings.IndexByte(uriBody, '?'); qIdx >= 0 {
		qvals, _ = url.ParseQuery(uriBody[qIdx+1:])
		uriBody = uriBody[:qIdx]
	} else {
		qvals = url.Values{}
	}

	parts := strings.SplitN(uriBody, "/", 2)
	kind := parts[0]
	rest := ""
	if len(parts) > 1 {
		rest = parts[1]
	}

	if !config.HasCapability(ag.Capabilities, "inspect:"+kind) {
		return nil, fmt.Errorf("[EPERM] agent %q lacks inspect capability for %q", ag.ID, kind)
	}

	switch kind {
	case "proc":
		agents, err := s.store.ListAgents(ctx)
		if err != nil {
			return nil, err
		}
		leases, err := s.store.ListActiveLeases(ctx, "")
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"agents": agents,
			"leases": leases,
		}, nil

	case "inbox":
		ack := true
		if in.Ack != nil {
			ack = *in.Ack
		}
		evs, err := s.store.ListInboxEvents(ctx, ag.ID, in.Limit, ack)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"events": evs,
			"acked":  ack,
		}, nil

	case "slot":
		if rest == "" {
			slots, err := s.store.ListSlots(ctx)
			if err != nil {
				return nil, err
			}
			var summaries []map[string]any
			for _, sl := range slots {
				if config.HasCapability(ag.Capabilities, "slot:read:"+sl.Key) {
					summaries = append(summaries, map[string]any{
						"key":        sl.Key,
						"version":    sl.Version,
						"summary":    sl.Summary,
						"updated_by": sl.UpdatedBy,
						"updated_at": sl.UpdatedAt,
					})
				}
			}
			return map[string]any{"slots": summaries}, nil
		}
		if !config.HasCapability(ag.Capabilities, "slot:read:"+rest) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks slot:read for %q", ag.ID, rest)
		}
		sl, err := s.store.GetSlot(ctx, rest)
		if err != nil {
			return nil, fmt.Errorf("[EINVAL] slot %q not found", rest)
		}
		return sl, nil

	case "obligation":
		if rest != "" {
			o, err := s.store.GetObligation(ctx, rest)
			if err != nil {
				return nil, fmt.Errorf("[EINVAL] obligation %q not found", rest)
			}
			return o, nil
		}
		status := qvals.Get("status")
		assignee := qvals.Get("assignee")
		if assignee == "self" {
			assignee = ag.ID
		}
		obls, err := s.store.ListObligations(ctx, status, assignee)
		if err != nil {
			return nil, err
		}
		return map[string]any{"obligations": obls}, nil

	case "bus":
		filter := rest
		if filter == "" {
			filter = "#"
		}
		if !config.HasCapability(ag.Capabilities, "sub:"+filter) {
			return nil, fmt.Errorf("[EPERM] agent %q lacks sub capability for %q", ag.ID, filter)
		}
		evs, err := s.store.ListEventsSince(ctx, filter, in.SinceSeq, in.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"events": evs}, nil

	case "transcript":
		if rest == "" {
			return nil, fmt.Errorf("[EINVAL] transcript URI requires agent_id")
		}
		// Supports aed://transcript/<agent_id> or aed://transcript/<agent_id>/turn/<turn_id>[?item_id=X&full=true]
		tParts := strings.Split(rest, "/")
		targetAgent := tParts[0]
		if targetAgent == "self" {
			targetAgent = ag.ID
		}
		var scope *int64
		if len(tParts) == 3 && tParts[1] == "turn" {
			id, err := strconv.ParseInt(tParts[2], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("[EINVAL] invalid turn id %q", tParts[2])
			}
			scope = &id
		}
		beforeID := int64(0)
		if beforeStr := qvals.Get("before_id"); beforeStr != "" {
			id, err := strconv.ParseInt(beforeStr, 10, 64)
			if err != nil || id <= 0 {
				return nil, fmt.Errorf("[EINVAL] invalid before_id %q", beforeStr)
			}
			beforeID = id
		}
		if in.Query != "" {
			hits, err := s.store.SearchTranscriptBefore(ctx, targetAgent, scope, beforeID, in.Query, in.Limit+1)
			if err != nil {
				return nil, err
			}
			return compactTranscriptMatches(hits, in.Limit), nil
		}
		if scope != nil {
			turnID := *scope
			full := qvals.Get("full") == "true"
			if itemIDStr := qvals.Get("item_id"); itemIDStr != "" {
				iid, err := strconv.ParseInt(itemIDStr, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("[EINVAL] invalid item_id %q", itemIDStr)
				}
				it, err := s.store.GetTranscriptItemByID(ctx, iid)
				if err != nil {
					return nil, fmt.Errorf("[EINVAL] transcript item %d not found", iid)
				}
				if it.TurnID != turnID || it.AgentID != targetAgent {
					return nil, fmt.Errorf("[EINVAL] item %d does not belong to %s turn %d", iid, targetAgent, turnID)
				}
				if !full {
					return compactTranscriptItem(*it), nil
				}
				return it, nil
			}
			turn, err := s.store.GetTurn(ctx, turnID)
			if err != nil {
				return nil, fmt.Errorf("[EINVAL] turn %d not found", turnID)
			}
			if turn.AgentID != targetAgent {
				return nil, fmt.Errorf("[EINVAL] turn %d does not belong to agent %q", turnID, targetAgent)
			}
			if full {
				items, err := s.store.GetTranscriptItems(ctx, turnID)
				if err != nil {
					return nil, err
				}
				if beforeID > 0 {
					older := make([]store.TranscriptItem, 0, len(items))
					for _, it := range items {
						if it.ID < beforeID {
							older = append(older, it)
						}
					}
					items = older
				}
				return map[string]any{
					"turn":  turn,
					"items": truncateItems(items, true),
				}, nil
			}
			items, err := s.store.GetTranscriptItemsBefore(ctx, turnID, beforeID, in.Limit+1)
			if err != nil {
				return nil, err
			}
			return compactTranscriptTurn(turn, items, in.Limit), nil
		}
		// Default: list recent turns for agent
		full := qvals.Get("full") == "true"
		fetchLimit := in.Limit + 1
		if full {
			fetchLimit = in.Limit
		}
		var turns []store.Turn
		var err error
		if beforeID > 0 {
			turns, err = s.store.ListTurnsBefore(ctx, targetAgent, beforeID, fetchLimit)
		} else {
			turns, err = s.store.ListTurns(ctx, targetAgent, fetchLimit)
		}
		if err != nil {
			return nil, err
		}
		if full {
			return map[string]any{"turns": turns}, nil
		}
		return compactTranscriptTurns(turns, in.Limit), nil

	case "files":
		if rest == "" {
			return nil, fmt.Errorf("[EINVAL] files URI requires relative path")
		}
		cleanPath := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(rest)), "./")
		touches, err := s.store.QueryFileTouches(ctx, cleanPath, in.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"file_touches": touches}, nil

	default:
		return nil, fmt.Errorf("[EINVAL] unsupported inspect scheme %q", kind)
	}
}

func truncateItems(items []store.TranscriptItem, full bool) []store.TranscriptItem {
	if full {
		return items
	}
	out := make([]store.TranscriptItem, len(items))
	for i, it := range items {
		out[i] = compactTranscriptItem(it)
	}
	return out
}

func compactTranscriptItem(it store.TranscriptItem) store.TranscriptItem {
	truncated := it.RawJSON != ""
	if preview, cut := truncateUTF8(it.ContentText, transcriptTextPreviewBytes); cut {
		removed := len(it.ContentText) - len(preview)
		if removed < 0 {
			removed = 0
		}
		it.ContentText = fmt.Sprintf("%s ... [truncated %d bytes; inspect with ?item_id=%d&full=true]", preview, removed, it.ID)
		truncated = true
	}
	if preview, cut := truncateUTF8(it.ToolName, transcriptToolNamePreviewBytes); cut {
		it.ToolName = preview + "... [truncated]"
		truncated = true
	}
	it.RawJSON = ""
	it.Truncated = truncated
	return it
}

func truncateUTF8(s string, maxBytes int) (string, bool) {
	if len(s) <= maxBytes && utf8.ValidString(s) {
		return s, false
	}
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s, true
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}

type pageMeta struct {
	Truncated    bool
	HasMore      bool
	NextBeforeID int64
}

// pageReserve measures the fixed response wrapper, including worst-case paging fields.
func pageReserve(key string, turn *store.Turn) int {
	probe := map[string]any{
		key:              []any{},
		"truncated":      true,
		"has_more":       true,
		"next_before_id": int64(9223372036854775807),
	}
	if turn != nil {
		probe["turn"] = turn
	}
	return serializedLen(probe)
}

// fitPage linearly sums serialized record sizes in retention order (newest first).
func fitPage[T any](items []T, limit, budget int, baseTruncated bool, idFn func(T) int64, truncFn func(T) bool) (int, pageMeta) {
	lookahead := false
	if limit > 0 && len(items) > limit {
		items = items[:limit]
		lookahead = true
	}
	used, k := 0, 0
	anyTruncated := false
	for i := range items {
		size := serializedLen(items[i])
		if i > 0 {
			size++
		}
		if used+size > budget {
			break
		}
		used += size
		k++
		if truncFn != nil && truncFn(items[i]) {
			anyTruncated = true
		}
	}
	hasMore := lookahead || k < len(items)
	meta := pageMeta{
		Truncated: baseTruncated || anyTruncated || hasMore,
		HasMore:   hasMore,
	}
	if hasMore && k > 0 {
		meta.NextBeforeID = idFn(items[k-1])
	}
	return k, meta
}

func compactTurn(t store.Turn) (store.Turn, bool) {
	truncated := false
	trim := func(s string, max int) string {
		if preview, cut := truncateUTF8(s, max); cut {
			truncated = true
			return preview + "... [truncated]"
		}
		return s
	}
	t.HumanPrompt = trim(t.HumanPrompt, transcriptTurnMetadataPreviewBytes)
	t.WakeType = trim(t.WakeType, transcriptTurnMetadataPreviewBytes)
	t.StopReason = trim(t.StopReason, transcriptTurnMetadataPreviewBytes)
	if len(t.TriggerSeqs) > transcriptTriggerSeqPreview {
		t.TriggerSeqs = append([]int64(nil), t.TriggerSeqs[:transcriptTriggerSeqPreview]...)
		truncated = true
	}
	if t.GitStart != nil {
		a, cut := compactGitAnchor(*t.GitStart)
		t.GitStart = &a
		truncated = truncated || cut
	}
	if t.GitEnd != nil {
		a, cut := compactGitAnchor(*t.GitEnd)
		t.GitEnd = &a
		truncated = truncated || cut
	}
	t.Truncated = truncated
	return t, truncated
}

func compactGitAnchor(a store.GitAnchor) (store.GitAnchor, bool) {
	truncated := false
	trim := func(s string) string {
		if preview, cut := truncateUTF8(s, transcriptTurnMetadataPreviewBytes); cut {
			truncated = true
			return preview + "... [truncated]"
		}
		return s
	}
	a.Host = trim(a.Host)
	a.Cwd = trim(a.Cwd)
	a.Branch = trim(a.Branch)
	a.HeadSHA = trim(a.HeadSHA)
	return a, truncated
}

func previewTurn(t store.Turn) (store.Turn, bool) {
	t, truncated := compactTurn(t)
	if serializedLen(t) > transcriptTurnPreviewMaxBytes {
		return store.Turn{ID: t.ID, Truncated: true}, true
	}
	return t, truncated
}

func compactTranscriptTurn(turn *store.Turn, items []store.TranscriptItem, limit int) map[string]any {
	turnCopy, turnTruncated := previewTurn(*turn)
	compact := truncateItems(items, false)
	fit := func(t store.Turn, truncated bool) (int, pageMeta) {
		return fitPage(compact, limit, transcriptDefaultMaxBytes-pageReserve("items", &t), truncated,
			func(it store.TranscriptItem) int64 { return it.ID },
			func(it store.TranscriptItem) bool { return it.Truncated })
	}
	k, meta := fit(turnCopy, turnTruncated)
	if k == 0 && len(compact) > 0 {
		turnCopy = store.Turn{ID: turn.ID, Truncated: true}
		turnTruncated = true
		k, meta = fit(turnCopy, turnTruncated)
	}
	page := compact[:k]
	if k > 1 {
		rev := make([]store.TranscriptItem, k)
		for i := range rev {
			rev[i] = compact[k-1-i]
		}
		page = rev
	}
	res := map[string]any{"turn": &turnCopy, "items": page}
	applyPageMeta(res, meta)
	return res
}

func compactTranscriptMatches(hits []store.TranscriptItem, limit int) map[string]any {
	compact := truncateItems(hits, false)
	k, meta := fitPage(compact, limit, transcriptDefaultMaxBytes-pageReserve("matches", nil), false,
		func(it store.TranscriptItem) int64 { return it.ID },
		func(it store.TranscriptItem) bool { return it.Truncated })
	res := map[string]any{"matches": compact[:k]}
	applyPageMeta(res, meta)
	return res
}

func compactTranscriptTurns(turns []store.Turn, limit int) map[string]any {
	compact := make([]store.Turn, len(turns))
	for i, t := range turns {
		compact[i], _ = previewTurn(t)
	}
	k, meta := fitPage(compact, limit, transcriptDefaultMaxBytes-pageReserve("turns", nil), false,
		func(t store.Turn) int64 { return t.ID },
		func(t store.Turn) bool { return t.Truncated })
	res := map[string]any{"turns": compact[:k]}
	applyPageMeta(res, meta)
	return res
}

func applyPageMeta(res map[string]any, meta pageMeta) {
	if meta.Truncated {
		res["truncated"] = true
	}
	if meta.HasMore {
		res["has_more"] = true
		if meta.NextBeforeID > 0 {
			res["next_before_id"] = meta.NextBeforeID
		}
	}
}

func serializedLen(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}
