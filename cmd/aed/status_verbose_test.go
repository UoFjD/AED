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
	tests := []struct {
		name      string
		turnID    int64
		startedAt int64
		adapter   harness.AdapterStatus
		want      []string
		notWant   []string
	}{
		{
			name:      "started awaiting first update",
			turnID:    11,
			startedAt: now - 5000,
			adapter: harness.AdapterStatus{
				ActiveTurnID:    11,
				PromptStartedAt: now - 1200,
			},
			want: []string{
				"turn_id=11",
				"turn_elapsed_ms=",
				"prompt_started_at=",
				"prompt_elapsed_ms=",
				"last_update_age_ms=none",
				"no update yet",
			},
		},
		{
			name:      "session update age",
			turnID:    12,
			startedAt: now - 4000,
			adapter: harness.AdapterStatus{
				ActiveTurnID:    12,
				PromptStartedAt: now - 1000,
				LastUpdateAt:    now - 300,
			},
			want: []string{
				"turn_id=12",
				"turn_elapsed_ms=",
				"prompt_elapsed_ms=",
				"last_update_age_ms=",
			},
			notWant: []string{"no update yet"},
		},
		{
			name:      "running with no matching active prompt",
			turnID:    13,
			startedAt: now - 3000,
			adapter: harness.AdapterStatus{
				ActiveTurnID:    99,
				PromptStartedAt: 111111,
				LastUpdateAt:    222222,
			},
			want: []string{
				"turn_id=13",
				"turn_elapsed_ms=",
				"no matching active prompt",
			},
			notWant: []string{
				"prompt_started_at=",
				"prompt_elapsed_ms=",
				"last_update_age_ms=",
				"111111",
				"222222",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := &daemon.StatusResult{
				Agents: []store.Agent{{ID: "worker"}},
				Adapters: map[string]harness.AdapterStatus{
					"worker": tc.adapter,
				},
				Verbose: &daemon.VerboseStatus{
					Agents: map[string]daemon.AgentVerboseStatus{
						"worker": {
							LastTurn: &daemon.StatusTurn{
								ID:        tc.turnID,
								Status:    "running",
								StartedAt: tc.startedAt,
							},
						},
					},
				},
			}
			var buf bytes.Buffer
			writeStatusVerbose(&buf, st)
			out := buf.String()
			for _, want := range tc.want {
				if !strings.Contains(out, want) {
					t.Errorf("verbose output missing %q:\n%s", want, out)
				}
			}
			for _, bad := range tc.notWant {
				if strings.Contains(out, bad) {
					t.Errorf("verbose output unexpectedly contains %q:\n%s", bad, out)
				}
			}
		})
	}
}

func TestWriteStatusVerboseOmitsLivenessForNonRunningTurn(t *testing.T) {
	st := &daemon.StatusResult{
		Agents: []store.Agent{{ID: "worker"}},
		Adapters: map[string]harness.AdapterStatus{
			"worker": {ActiveTurnID: 7, PromptStartedAt: 111111, LastUpdateAt: 222222},
		},
		Verbose: &daemon.VerboseStatus{
			Agents: map[string]daemon.AgentVerboseStatus{
				"worker": {
					LastTurn: &daemon.StatusTurn{ID: 7, Status: "completed", StartedAt: 1000},
				},
			},
		},
	}
	var buf bytes.Buffer
	writeStatusVerbose(&buf, st)
	out := buf.String()
	for _, bad := range []string{"turn_elapsed_ms=", "prompt_elapsed_ms=", "last_update_age_ms=", "no update yet", "no matching active prompt"} {
		if strings.Contains(out, bad) {
			t.Errorf("non-running verbose output unexpectedly contains %q:\n%s", bad, out)
		}
	}
}
