package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

const transcriptTruncateBytes = 4096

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
		turnScoped := len(tParts) == 3 && tParts[1] == "turn"
		if in.Query != "" && !turnScoped {
			hits, err := s.store.SearchTranscript(ctx, targetAgent, in.Query, in.Limit)
			if err != nil {
				return nil, err
			}
			return map[string]any{"matches": truncateItems(hits, false)}, nil
		}
		if turnScoped {
			turnID, err := strconv.ParseInt(tParts[2], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("[EINVAL] invalid turn id %q", tParts[2])
			}
			full := qvals.Get("full") == "true"
			if itemIDStr := qvals.Get("item_id"); in.Query == "" && itemIDStr != "" {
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
					arr := truncateItems([]store.TranscriptItem{*it}, false)
					return arr[0], nil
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
			if in.Query != "" {
				hits, err := s.store.SearchTranscriptTurn(ctx, targetAgent, turnID, in.Query, in.Limit)
				if err != nil {
					return nil, err
				}
				return map[string]any{"matches": truncateItems(hits, false)}, nil
			}
			items, err := s.store.GetTranscriptItems(ctx, turnID)
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"turn":  turn,
				"items": truncateItems(items, full),
			}, nil
		}
		// Default: list recent turns for agent
		turns, err := s.store.ListTurns(ctx, targetAgent, in.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"turns": turns}, nil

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
		if it.Kind == "tool_result" && len(it.ContentText) > transcriptTruncateBytes {
			it.ContentText = it.ContentText[:transcriptTruncateBytes] +
				fmt.Sprintf(" ... [truncated %d bytes; inspect with ?item_id=%d&full=true]", len(it.ContentText)-transcriptTruncateBytes, it.ID)
		}
		out[i] = it
	}
	return out
}
