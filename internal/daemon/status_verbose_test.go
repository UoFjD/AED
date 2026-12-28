package daemon_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"

	_ "modernc.org/sqlite"
)

func TestStatusVerboseReportsWakeFactsBudgetsAndNoPayloads(t *testing.T) {
	mockBin := buildMockACP(t)
	ws, cfgPath := writeTestWorkspace(t, mockBin)
	cfgRaw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	cfgRaw = []byte(strings.Replace(string(cfgRaw), "wake_debounce_ms = 50", "wake_debounce_ms = 50\nmax_concurrent_turns = 2\nmax_total_turns = 5", 1))
	if err := os.WriteFile(cfgPath, cfgRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	rtDir, err := os.MkdirTemp("/tmp", "aed-status-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(rtDir)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = d.Run(ctx) }()

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !daemon.IsRunning(paths) {
		time.Sleep(25 * time.Millisecond)
	}
	if !daemon.IsRunning(paths) {
		t.Fatal("daemon did not become ready")
	}
	defer func() {
		if cl, err := daemon.Dial(paths.RunSock); err == nil {
			_ = cl.Down(context.Background())
			_ = cl.Close()
		}
	}()

	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()
	// Keep the scheduler from claiming the synthetic pending turn during this status snapshot.
	if err := cl.Flatline(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cl.Pub(ctx, "bus/missed", `{"secret":"PAYLOAD-SECRET"}`); err != nil {
		t.Fatalf("Pub: %v", err)
	}

	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)", paths.StateDB))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UnixMilli()
	deadlineMS := now + 60_000
	if _, err := db.Exec(`UPDATE agents SET mask_non_irq=1, last_wake_eval_seq=2, last_inbox_ack_seq=1, turns_used=3, max_turns=10, context_tokens_est=320 WHERE id='arch'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO subscriptions(agent_id,topic_filter,wake_since_seq,created_seq) VALUES('arch','bus/missed',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO waits(id,agent_id,armed_at_seq,armed_ttl,any_filters_json,all_filters_json,obligation_ids_json,deadline_ms,status,created_at) VALUES('w_missed','arch',2,5,'["bus/missed"]','[]','[]',?, 'armed', ?)`, deadlineMS, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO turns(agent_id,trigger_seqs_json,inherited_ttl,status,wake_type,started_at) VALUES('arch','[]',8,'pending','subscription',?)`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO turns(agent_id,trigger_seqs_json,inherited_ttl,status,wake_type,started_at) VALUES('arch','[]',8,'running','subscription',?)`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO turns(agent_id,trigger_seqs_json,inherited_ttl,status,wake_type,human_prompt,input_tokens,cached_tokens,output_tokens,stop_reason,started_at,ended_at) VALUES('arch','[6,7]',7,'completed','subscription','SECRET-PROMPT-DO-NOT-SHOW',120,40,30,'end_turn',?,?)`, now, now); err != nil {
		t.Fatal(err)
	}

	def, err := cl.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if def.Verbose != nil {
		t.Fatalf("default status unexpectedly includes verbose data: %+v", def.Verbose)
	}
	defJSON, _ := json.Marshal(def)
	if strings.Contains(string(defJSON), `"verbose"`) {
		t.Fatalf("default status JSON should omit verbose: %s", defJSON)
	}

	st, err := cl.StatusVerbose(ctx)
	if err != nil {
		t.Fatalf("StatusVerbose: %v", err)
	}
	if st.Verbose == nil {
		t.Fatal("verbose status missing extra data")
	}
	if st.Verbose.DatabaseBytes <= 0 {
		t.Fatalf("database bytes = %d, want > 0", st.Verbose.DatabaseBytes)
	}
	if st.Verbose.Limits == nil {
		t.Fatal("verbose status missing instance limits")
	}
	lim := st.Verbose.Limits
	if lim.MaxConcurrentTurns != 2 || lim.RunningTurns != 1 || lim.MaxTotalTurns != 5 || lim.TotalTurns != 3 {
		t.Fatalf("unexpected verbose limits: %+v", lim)
	}
	av, ok := st.Verbose.Agents["arch"]
	if !ok {
		t.Fatalf("verbose status missing arch: %+v", st.Verbose.Agents)
	}
	if av.ReportedModel != "unknown" {
		t.Fatalf("reported model = %q, want unknown", av.ReportedModel)
	}
	if av.RemainingTurns != 7 {
		t.Fatalf("remaining turns = %d, want 7", av.RemainingTurns)
	}
	foundSub := false
	for _, sub := range av.Subscriptions {
		if sub.TopicFilter == "bus/missed" {
			foundSub = true
			if !sub.Wake || sub.WakeSinceSeq == nil || *sub.WakeSinceSeq != 1 || sub.CreatedSeq != 1 {
				t.Fatalf("unexpected subscription: %+v", sub)
			}
		}
	}
	if !foundSub {
		t.Fatalf("missing bus/missed subscription: %+v", av.Subscriptions)
	}
	if len(av.ActiveWaits) != 1 {
		t.Fatalf("active waits = %+v, want 1", av.ActiveWaits)
	}
	w := av.ActiveWaits[0]
	if w.ID != "w_missed" || w.ArmedAtSeq != 2 || w.ArmedTTL != 5 || len(w.AnyFilters) != 1 || w.AnyFilters[0] != "bus/missed" || w.DeadlineMS == nil || *w.DeadlineMS != deadlineMS {
		t.Fatalf("unexpected active wait: %+v", w)
	}
	if av.LastTurn == nil {
		t.Fatal("missing last turn summary")
	}
	if av.LastTurn.ID == 0 || len(av.LastTurn.TriggerSeqs) != 2 || av.LastTurn.TriggerSeqs[0] != 6 || av.LastTurn.TriggerSeqs[1] != 7 || av.LastTurn.InheritedTTL != 7 {
		t.Fatalf("unexpected last turn: %+v", av.LastTurn)
	}
	if av.LastTurn.InputTokens != 120 || av.LastTurn.CachedTokens != 40 || av.LastTurn.OutputTokens != 30 {
		t.Fatalf("unexpected last turn usage: %+v", av.LastTurn)
	}
	var archAgent *struct {
		MaskNonIRQ      bool
		LastWakeEvalSeq int64
		LastInboxAckSeq int64
	}
	for _, ag := range st.Agents {
		if ag.ID == "arch" {
			archAgent = &struct {
				MaskNonIRQ      bool
				LastWakeEvalSeq int64
				LastInboxAckSeq int64
			}{ag.MaskNonIRQ, ag.LastWakeEvalSeq, ag.LastInboxAckSeq}
		}
	}
	if archAgent == nil || !archAgent.MaskNonIRQ || archAgent.LastWakeEvalSeq != 2 || archAgent.LastInboxAckSeq != 1 {
		t.Fatalf("unexpected arch mask/cursors: %+v", archAgent)
	}
	raw, _ := json.Marshal(st)
	if strings.Contains(string(raw), "PAYLOAD-SECRET") || strings.Contains(string(raw), "SECRET-PROMPT-DO-NOT-SHOW") {
		t.Fatalf("verbose status leaked payload or prompt: %s", raw)
	}
}
