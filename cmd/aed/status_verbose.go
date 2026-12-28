package main

import (
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/aed-runtime/aed/internal/daemon"
)

func formatRemainingLimit(limit, used int) string {
	if limit <= 0 {
		return "unlimited"
	}
	return strconv.Itoa(max(0, limit-used))
}

func writeStatusVerbose(w io.Writer, st *daemon.StatusResult) {
	fmt.Fprintln(w, "\nVerbose:")
	var dbBytes, walBytes int64
	agents := map[string]daemon.AgentVerboseStatus{}
	var limits daemon.InstanceLimitsStatus
	if st.Verbose != nil {
		dbBytes = st.Verbose.DatabaseBytes
		walBytes = st.Verbose.WALBytes
		agents = st.Verbose.Agents
		if st.Verbose.Limits != nil {
			limits = *st.Verbose.Limits
		}
	}
	fmt.Fprintf(w, "  sqlite: bytes=%d wal_bytes=%d\n", dbBytes, walBytes)
	fmt.Fprintf(w, "  limits: max_concurrent_turns=%s running_turns=%d remaining_concurrent_turns=%s max_total_turns=%s total_turns=%d remaining_total_turns=%s\n",
		formatRemainingLimit(limits.MaxConcurrentTurns, 0),
		limits.RunningTurns,
		formatRemainingLimit(limits.MaxConcurrentTurns, limits.RunningTurns),
		formatRemainingLimit(limits.MaxTotalTurns, 0),
		limits.TotalTurns,
		formatRemainingLimit(limits.MaxTotalTurns, limits.TotalTurns),
	)

	now := time.Now().UnixMilli()
	for _, ag := range st.Agents {
		a := st.Adapters[ag.ID]
		av, ok := agents[ag.ID]
		if !ok {
			av.RemainingTurns = ag.MaxTurns - ag.TurnsUsed
			if av.RemainingTurns < 0 {
				av.RemainingTurns = 0
			}
		}
		requested := "(none)"
		if a.RequestedModel != "" {
			requested = strconv.Quote(a.RequestedModel)
		}
		selection := a.Selection
		if selection == "" {
			selection = "none"
		}
		actual := av.ReportedModel
		if actual == "" {
			actual = "unknown"
		}
		failureStage := a.FailureStage
		if failureStage == "" {
			failureStage = "none"
		}

		fmt.Fprintf(w, "\n%s:\n", ag.ID)
		fmt.Fprintf(w, "  model: requested=%s selection=%s actual=%s\n", requested, selection, actual)
		fmt.Fprintf(w, "  adapter: failure_stage=%s\n", failureStage)
		if a.Stderr != "" {
			fmt.Fprintf(w, "  adapter stderr: %q\n", a.Stderr)
		}
		fmt.Fprintf(w, "  watch: mask_non_irq=%v\n", ag.MaskNonIRQ)
		fmt.Fprintf(w, "  cursors: wake_eval_seq=%d inbox_ack_seq=%d max_seq=%d\n",
			ag.LastWakeEvalSeq, ag.LastInboxAckSeq, st.LatestSeq)

		if len(av.Subscriptions) == 0 {
			fmt.Fprintln(w, "  subscriptions: none")
		} else {
			fmt.Fprintln(w, "  subscriptions:")
			for _, sub := range av.Subscriptions {
				since := "none"
				if sub.WakeSinceSeq != nil {
					since = strconv.FormatInt(*sub.WakeSinceSeq, 10)
				}
				fmt.Fprintf(w, "    - filter=%s wake=%v wake_since_seq=%s created_seq=%d\n",
					sub.TopicFilter, sub.Wake, since, sub.CreatedSeq)
			}
		}

		if len(av.ActiveWaits) == 0 {
			fmt.Fprintln(w, "  active_waits: none")
		} else {
			fmt.Fprintln(w, "  active_waits:")
			for _, wt := range av.ActiveWaits {
				line := fmt.Sprintf("    - id=%s armed_at_seq=%d armed_ttl=%d any=%v all=%v obligations=%v",
					wt.ID, wt.ArmedAtSeq, wt.ArmedTTL, wt.AnyFilters, wt.AllFilters, wt.ObligationIDs)
				if wt.DeadlineMS != nil {
					rem := *wt.DeadlineMS - now
					if rem < 0 {
						rem = 0
					}
					line += fmt.Sprintf(" deadline_ms=%d remaining_ms=%d", *wt.DeadlineMS, rem)
				}
				fmt.Fprintln(w, line)
			}
		}

		fmt.Fprintf(w, "  budget: turns_used=%d max_turns=%d remaining_turns=%d context_tokens_est=%d\n",
			ag.TurnsUsed, ag.MaxTurns, av.RemainingTurns, ag.ContextTokensEst)
		if av.LastTurn == nil {
			fmt.Fprintln(w, "  usage: unreported (no turns)")
			fmt.Fprintln(w, "  last_turn: none")
		} else {
			lt := av.LastTurn
			if lt.InputTokens == 0 && lt.CachedTokens == 0 && lt.OutputTokens == 0 {
				fmt.Fprintln(w, "  usage: unreported (no usage in last turn)")
			} else {
				fmt.Fprintf(w, "  usage: input_tokens=%d cached_tokens=%d output_tokens=%d stop_reason=%s\n",
					lt.InputTokens, lt.CachedTokens, lt.OutputTokens, lt.StopReason)
			}
			waitID := lt.WaitID
			if waitID == "" {
				waitID = "none"
			}
			wakeType := lt.WakeType
			if wakeType == "" {
				wakeType = "none"
			}
			fmt.Fprintf(w, "  last_turn: id=%d status=%s wake_type=%s wait_id=%s trigger_seqs=%v inherited_ttl=%d\n",
				lt.ID, lt.Status, wakeType, waitID, lt.TriggerSeqs, lt.InheritedTTL)
			if lt.Status == "running" {
				turnElapsed := max(int64(0), now-lt.StartedAt)
				line := fmt.Sprintf("  liveness: turn_id=%d turn_elapsed_ms=%d", lt.ID, turnElapsed)
				if a.ActiveTurnID == lt.ID && a.PromptStartedAt > 0 {
					promptElapsed := max(int64(0), now-a.PromptStartedAt)
					line += fmt.Sprintf(" prompt_started_at=%d prompt_elapsed_ms=%d", a.PromptStartedAt, promptElapsed)
					if a.LastUpdateAt > 0 {
						line += fmt.Sprintf(" last_update_age_ms=%d", max(int64(0), now-a.LastUpdateAt))
					} else {
						line += " last_update_age_ms=none (no update yet)"
					}
				} else {
					line += " (running with no matching active prompt)"
				}
				fmt.Fprintln(w, line)
			}
		}
	}
}
