package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/store"
)

func TestWriteStatusVerboseReportsInstanceLimits(t *testing.T) {
	base := &daemon.StatusResult{
		Instance: "demo",
		Verbose: &daemon.VerboseStatus{
			DatabaseBytes: 1,
			Limits: &daemon.InstanceLimitsStatus{
				MaxConcurrentTurns: 2,
				RunningTurns:       1,
				MaxTotalTurns:      5,
				TotalTurns:         3,
			},
			Agents: map[string]daemon.AgentVerboseStatus{},
		},
	}
	var buf bytes.Buffer
	writeStatusVerbose(&buf, base)
	out := buf.String()
	for _, want := range []string{
		"max_concurrent_turns=2",
		"running_turns=1",
		"remaining_concurrent_turns=1",
		"max_total_turns=5",
		"total_turns=3",
		"remaining_total_turns=2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("verbose limits missing %q:\n%s", want, out)
		}
	}

	unlimited := &daemon.StatusResult{
		Verbose: &daemon.VerboseStatus{
			Limits: &daemon.InstanceLimitsStatus{
				MaxConcurrentTurns: 0,
				RunningTurns:       0,
				MaxTotalTurns:      0,
				TotalTurns:         4,
			},
		},
	}
	buf.Reset()
	writeStatusVerbose(&buf, unlimited)
	out = buf.String()
	for _, want := range []string{
		"max_concurrent_turns=unlimited",
		"running_turns=0",
		"remaining_concurrent_turns=unlimited",
		"max_total_turns=unlimited",
		"total_turns=4",
		"remaining_total_turns=unlimited",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("unlimited verbose limits missing %q:\n%s", want, out)
		}
	}

	exhausted := &daemon.StatusResult{
		Verbose: &daemon.VerboseStatus{
			Limits: &daemon.InstanceLimitsStatus{
				MaxConcurrentTurns: 1,
				RunningTurns:       1,
				MaxTotalTurns:      3,
				TotalTurns:         3,
			},
		},
	}
	buf.Reset()
	writeStatusVerbose(&buf, exhausted)
	out = buf.String()
	for _, want := range []string{
		"remaining_concurrent_turns=0",
		"remaining_total_turns=0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("exhausted verbose limits missing %q:\n%s", want, out)
		}
	}
}

func TestWriteStatusVerboseExplainsWakeAndHidesSecrets(t *testing.T) {
	deadline := int64(4102444800000)
	since := int64(1)
	st := &daemon.StatusResult{
		Instance:  "demo",
		LatestSeq: 9,
		Agents: []store.Agent{{
			ID:               "masked",
			MaskNonIRQ:       true,
			TurnsUsed:        2,
			MaxTurns:         5,
			LastWakeEvalSeq:  3,
			LastInboxAckSeq:  2,
			ContextTokensEst: 44,
		}},
		Adapters: map[string]harness.AdapterStatus{
			"masked": {
				RequestedModel: "req-model",
				Selection:      "unconfirmed",
				FailureStage:   "session/load",
				Stderr:         "adapter line",
			},
		},
		Verbose: &daemon.VerboseStatus{
			DatabaseBytes: 12345, WALBytes: 4096,
			Agents: map[string]daemon.AgentVerboseStatus{
				"masked": {
					ReportedModel:  "unknown",
					RemainingTurns: 3,
					Subscriptions: []store.Subscription{{
						AgentID:      "masked",
						TopicFilter:  "bus/masked",
						Wake:         true,
						WakeSinceSeq: &since,
						CreatedSeq:   1,
					}},
					ActiveWaits: []store.Wait{{
						ID:         "w_masked",
						AgentID:    "masked",
						ArmedAtSeq: 3,
						ArmedTTL:   8,
						AnyFilters: []string{"bus/masked"},
						DeadlineMS: &deadline,
						Status:     "armed",
					}},
				},
			},
		},
	}
	var buf bytes.Buffer
	writeStatusVerbose(&buf, st)
	out := buf.String()
	for _, want := range []string{
		"sqlite: bytes=12345 wal_bytes=4096",
		"masked",
		"mask_non_irq=true",
		"wake_eval_seq=3",
		"inbox_ack_seq=2",
		"max_seq=9",
		"bus/masked",
		"wake_since_seq=1",
		"w_masked",
		"armed_ttl=8",
		"deadline_ms=4102444800000",
		"remaining_turns=3",
		"context_tokens_est=44 (last completed turn input+output, not live window usage)",
		"usage: unreported",
		"requested=\"req-model\"",
		"selection=unconfirmed",
		"actual=unknown",
		"failure_stage=session/load",
		"adapter line",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("verbose output missing %q:\n%s", want, out)
		}
	}
}

func TestWriteStatusVerboseShowsPromptLiveness(t *testing.T) {
	now := time.Now().UnixMilli()
	for _, tc := range []struct {
		name, status         string
		promptID, lastUpdate int64
		want, absent         string
	}{
		{"silent", "running", 7, 0, "no update yet", "no matching active prompt"},
		{"updated", "running", 7, now - 200, "last_update_age_ms=", "no update yet"},
		{"stale", "running", 6, now - 200, "no matching active prompt", "prompt_elapsed_ms="},
		{"ended", "completed", 7, now - 200, "status=completed", "turn_elapsed_ms="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &daemon.StatusResult{
				Agents:   []store.Agent{{ID: "worker"}},
				Adapters: map[string]harness.AdapterStatus{"worker": {ActiveTurnID: tc.promptID, PromptStartedAt: now - 800, LastUpdateAt: tc.lastUpdate}},
				Verbose: &daemon.VerboseStatus{Agents: map[string]daemon.AgentVerboseStatus{"worker": {
					LastTurn: &daemon.StatusTurn{ID: 7, Status: tc.status, StartedAt: now - 1000},
				}}},
			}
			var buf bytes.Buffer
			writeStatusVerbose(&buf, st)
			out := buf.String()
			if !strings.Contains(out, tc.want) || strings.Contains(out, tc.absent) {
				t.Fatal(out)
			}
			if tc.status == "running" && !strings.Contains(out, "turn_elapsed_ms=") {
				t.Fatal(out)
			}
			if tc.status == "running" && tc.promptID == 7 && !strings.Contains(out, "prompt_elapsed_ms=") {
				t.Fatal(out)
			}
		})
	}
}
