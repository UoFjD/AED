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
	transcriptDefaultMaxBytes      = 8192
	transcriptTextPreviewBytes     = 512
	transcriptToolNamePreviewBytes = 64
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
			var hits []store.TranscriptItem
			var err error
			if beforeID > 0 {
				hits, err = s.store.SearchTranscriptBefore(ctx, targetAgent, scope, beforeID, in.Query, in.Limit)
			} else {
				hits, err = s.store.SearchTranscript(ctx, targetAgent, scope, in.Query, in.Limit)
			}
			if err != nil {
				return nil, err
			}
			return compactTranscriptMatches(hits), nil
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
			if full {
				return map[string]any{
					"turn":  turn,
					"items": truncateItems(items, true),
				}, nil
			}
			return compactTranscriptTurn(turn, items), nil
		}
		// Default: list recent turns for agent
		var turns []store.Turn
		var err error
		if beforeID > 0 {
			turns, err = s.store.ListTurnsBefore(ctx, targetAgent, beforeID, in.Limit)
		} else {
			turns, err = s.store.ListTurns(ctx, targetAgent, in.Limit)
		}
		if err != nil {
			return nil, err
		}
		return compactTranscriptTurns(turns), nil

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

func anyItemTruncated(items []store.TranscriptItem) bool {
	for _, it := range items {
		if it.Truncated {
			return true
		}
	}
	return false
}

func compactTranscriptTurn(turn *store.Turn, items []store.TranscriptItem) map[string]any {
	turnCopy := *turn
	turnTruncated := false
	if preview, cut := truncateUTF8(turnCopy.HumanPrompt, transcriptTextPreviewBytes); cut {
		turnCopy.HumanPrompt = preview + "... [truncated]"
		turnTruncated = true
	}
	compact := truncateItems(items, false)
	selected := []store.TranscriptItem{}
	for i := len(compact) - 1; i >= 0; i-- {
		cand := make([]store.TranscriptItem, 0, len(selected)+1)
		cand = append(cand, compact[i])
		cand = append(cand, selected...)
		omitted := i > 0
		res := transcriptTurnResult(&turnCopy, cand, omitted, turnTruncated || omitted || anyItemTruncated(cand))
		if serializedLen(res) > transcriptDefaultMaxBytes {
			break
		}
		selected = cand
	}
	omitted := len(selected) < len(compact)
	return transcriptTurnResult(&turnCopy, selected, omitted, turnTruncated || omitted || anyItemTruncated(selected))
}

func transcriptTurnResult(turn *store.Turn, items []store.TranscriptItem, omitted, truncated bool) map[string]any {
	if items == nil {
		items = []store.TranscriptItem{}
	}
	res := map[string]any{"turn": turn, "items": items}
	if truncated {
		res["truncated"] = true
	}
	if omitted {
		res["has_more"] = true
		if len(items) > 0 {
			res["next_before_id"] = items[0].ID
		}
	}
	return res
}

func compactTranscriptMatches(hits []store.TranscriptItem) map[string]any {
	compact := truncateItems(hits, false)
	selected := []store.TranscriptItem{}
	for i := range compact {
		cand := make([]store.TranscriptItem, 0, len(selected)+1)
		cand = append(cand, selected...)
		cand = append(cand, compact[i])
		omitted := i+1 < len(compact)
		res := transcriptMatchesResult(cand, omitted, omitted || anyItemTruncated(cand))
		if serializedLen(res) > transcriptDefaultMaxBytes {
			break
		}
		selected = cand
	}
	omitted := len(selected) < len(compact)
	return transcriptMatchesResult(selected, omitted, omitted || anyItemTruncated(selected))
}

func transcriptMatchesResult(items []store.TranscriptItem, omitted, truncated bool) map[string]any {
	if items == nil {
		items = []store.TranscriptItem{}
	}
	res := map[string]any{"matches": items}
	if truncated {
		res["truncated"] = true
	}
	if omitted {
		res["has_more"] = true
		if len(items) > 0 {
			res["next_before_id"] = items[len(items)-1].ID
		}
	}
	return res
}

func compactTranscriptTurns(turns []store.Turn) map[string]any {
	compact := make([]store.Turn, len(turns))
	anyTrunc := false
	for i, t := range turns {
		if preview, cut := truncateUTF8(t.HumanPrompt, transcriptTextPreviewBytes); cut {
			t.HumanPrompt = preview + "... [truncated]"
			anyTrunc = true
		}
		compact[i] = t
	}
	selected := []store.Turn{}
	for i := range compact {
		cand := make([]store.Turn, 0, len(selected)+1)
		cand = append(cand, selected...)
		cand = append(cand, compact[i])
		omitted := i+1 < len(compact)
		res := transcriptTurnsResult(cand, omitted, anyTrunc || omitted)
		if serializedLen(res) > transcriptDefaultMaxBytes {
			break
		}
		selected = cand
	}
	omitted := len(selected) < len(compact)
	return transcriptTurnsResult(selected, omitted, anyTrunc || omitted)
}

func transcriptTurnsResult(turns []store.Turn, omitted, truncated bool) map[string]any {
	if turns == nil {
		turns = []store.Turn{}
	}
	res := map[string]any{"turns": turns}
	if truncated {
		res["truncated"] = true
	}
	if omitted {
		res["has_more"] = true
		if len(turns) > 0 {
			res["next_before_id"] = turns[len(turns)-1].ID
		}
	}
	return res
}

func serializedLen(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}
