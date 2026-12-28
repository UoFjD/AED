package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/store"
)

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
			DatabaseBytes: 12345,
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
		"sqlite: bytes=12345",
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
