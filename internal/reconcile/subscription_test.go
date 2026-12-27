package reconcile

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

// No background loop: explicitly choose when the scheduler observes each change.
type watchFixture struct {
	t    *testing.T
	path string
	st   *store.Store
	rec  *Reconciler
}

func newWatchFixture(t *testing.T) *watchFixture {
	f := &watchFixture{t: t, path: filepath.Join(t.TempDir(), "state.db")}
	f.open()
	t.Cleanup(func() { f.st.Close() })
	if err := f.st.UpsertAgent(t.Context(), store.Agent{ID: "a", Preset: "mock", State: "idle", Capabilities: []string{"sub:#", "wake:#", "inspect:*"}}); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *watchFixture) open() {
	st, err := store.Open(f.path)
	if err != nil {
		f.t.Fatal(err)
	}
	f.st = st
	f.rec = &Reconciler{store: st, activeTurns: map[string]*activeTurnState{}, trigger: make(chan struct{}, 1)}
}

func (f *watchFixture) tool(name, args string) {
	f.t.Helper()
	srv := mcp.New(&config.Config{}, f.st, nil, f.rec, nil)
	if _, err := srv.CallTool(f.t.Context(), "a", name, json.RawMessage(args)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *watchFixture) emit(target string) int64 {
	e, err := f.st.InsertEvent(f.t.Context(), store.Event{Topic: "bus/x", Sender: "ext:test", GroundingTTL: 8, EffectiveTarget: target})
	if err != nil {
		f.t.Fatal(err)
	}
	return e.Seq
}

func checkSeqs(t *testing.T, events []store.Event, want []int64) {
	t.Helper()
	var got []int64
	for _, e := range events {
		got = append(got, e.Seq)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("seqs %v, want %v", got, want)
	}
}

func (f *watchFixture) inbox(ack bool, want ...int64) {
	f.t.Helper()
	evs, err := f.st.ListInboxEvents(f.t.Context(), "a", 50, ack)
	if err != nil {
		f.t.Fatal(err)
	}
	checkSeqs(f.t, evs, want)
}

func (f *watchFixture) scan(want ...int64) {
	f.t.Helper()
	ctx := f.t.Context()
	ag, err := f.st.GetAgent(ctx, "a")
	if err != nil {
		f.t.Fatal(err)
	}
	var evs []store.Event
	if candidate := f.rec.evaluateAgent(ctx, *ag, 0); candidate != nil {
		evs = candidate.events
	}
	checkSeqs(f.t, evs, want)
}

const (
	wakeBus    = `{"subscribe":[{"filter":"bus/#","wake":true}]}`
	passiveBus = `{"subscribe":[{"filter":"bus/#","wake":false}]}`
	removeBus  = `{"unsubscribe":["bus/#"]}`
)

func TestWatchRegistrationOrder(t *testing.T) {
	for _, order := range []string{"masked", "scan-before", "scan-after"} {
		t.Run(order, func(t *testing.T) {
			f := newWatchFixture(t)
			if order == "masked" {
				f.tool("aed_watch", `{"mask_non_irq":true}`)
			}
			f.emit("")
			if order != "scan-after" {
				f.scan()
			}
			f.tool("aed_watch", wakeBus)
			if order == "masked" {
				f.scan()
				f.tool("aed_watch", `{"mask_non_irq":false}`)
			}
			f.scan()
			f.inbox(false)
			next := f.emit("")
			f.scan(next)
			f.inbox(false, next)
		})
	}
}

func TestPassiveHistoryAndAckIndependentOfWake(t *testing.T) {
	f := newWatchFixture(t)
	f.emit("")
	f.tool("aed_watch", passiveBus)
	f.inbox(false)
	if n, err := f.st.CountUnreadInbox(t.Context(), "a"); err != nil || n != 0 {
		t.Fatalf("unread %d: %v", n, err)
	}
	old := f.emit("")
	f.tool("aed_watch", wakeBus)
	fresh := f.emit("")
	f.tool("aed_watch", wakeBus)
	f.inbox(true, old, fresh)
	f.inbox(false)
	f.scan(fresh)
}

func TestWatchSwitchRestartAndResubscribe(t *testing.T) {
	f := newWatchFixture(t)
	f.tool("aed_watch", wakeBus)
	first := f.emit("")
	f.tool("aed_watch", passiveBus)
	second := f.emit("")
	f.tool("aed_watch", wakeBus)
	third := f.emit("")
	if err := f.st.Close(); err != nil {
		t.Fatal(err)
	}
	f.open()
	f.tool("aed_watch", wakeBus)
	f.scan(third)
	f.inbox(false, first, second, third)
	f.tool("aed_watch", removeBus)
	f.emit("")
	f.tool("aed_watch", wakeBus)
	last := f.emit("")
	f.scan(last)
	f.inbox(false, last)
}

func TestWatchOverlapAndDirectRoute(t *testing.T) {
	f := newWatchFixture(t)
	direct := f.emit("a")
	f.tool("aed_watch", passiveBus)
	passive := f.emit("")
	f.tool("aed_watch", `{"subscribe":[{"filter":"bus/x","wake":true}]}`)
	both := f.emit("")
	f.inbox(false, direct, passive, both)
	f.scan(direct, both)
	f.tool("aed_watch", removeBus)
	f.inbox(false, direct, both)
}

func TestWatchDoesNotConstrainAwait(t *testing.T) {
	f := newWatchFixture(t)
	start := f.emit("")
	f.rec.activeTurns["a"] = &activeTurnState{turnID: 1, startSeq: start, ttl: 8}
	reply := f.emit("")
	f.tool("aed_watch", wakeBus)
	f.tool("aed_watch", `{"mask_non_irq":true}`)
	f.tool("aed_await", `{"any_topics":["bus/x"],"timeout_sec":60}`)
	delete(f.rec.activeTurns, "a")
	f.scan(reply)
}

func TestWatchBatchRollback(t *testing.T) {
	f := newWatchFixture(t)
	db, err := sql.Open("sqlite", f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TRIGGER reject_mask BEFORE UPDATE OF mask_non_irq ON agents BEGIN SELECT RAISE(ABORT,'mask rejected'); END`); err != nil {
		t.Fatal(err)
	}
	srv := mcp.New(&config.Config{}, f.st, nil, f.rec, nil)
	if _, err = srv.CallTool(t.Context(), "a", "aed_watch", json.RawMessage(`{"subscribe":[{"filter":"bus/#","wake":true}],"mask_non_irq":true}`)); err == nil {
		t.Fatal("expected mask error")
	}
	f.emit("")
	f.scan()
	f.inbox(false)
}

func TestWatchChangedBeforeCommit(t *testing.T) {
	f := newWatchFixture(t)
	ctx := t.Context()
	f.tool("aed_watch", wakeBus)
	seq := f.emit("")
	ag, err := f.st.GetAgent(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	cand := f.rec.evaluateAgent(ctx, *ag, 0)
	if cand == nil || cand.watch == nil {
		t.Fatal("expected subscription candidate")
	}
	f.tool("aed_watch", removeBus)
	if _, err = f.st.CommitWakeTurn(ctx, store.WakeCommitParams{AgentID: "a", WakeType: "subscription", ExpectedWatch: cand.watch, TriggerSeqs: []int64{seq}, AdvanceWakeSeq: seq}); err == nil {
		t.Fatal("committed cancelled subscription")
	}
	ag, err = f.st.GetAgent(ctx, "a")
	if err != nil || ag.LastWakeEvalSeq != 0 {
		t.Fatalf("advanced cursor on stale scan: %+v %v", ag, err)
	}
}

func TestStaticWatchNewAndRestarted(t *testing.T) {
	f := newWatchFixture(t)
	ctx := t.Context()
	f.emit("")
	static := []config.SubscriptionConfig{{Filter: "bus/#", Wake: true}}
	if err := f.st.ApplyWatch(ctx, "a", static, nil, nil); err != nil {
		t.Fatal(err)
	}
	queued := f.emit("")
	if err := f.st.Close(); err != nil {
		t.Fatal(err)
	}
	f.open()
	static = append(static, config.SubscriptionConfig{Filter: "bus/x", Wake: true})
	if err := f.st.ApplyWatch(ctx, "a", static, nil, nil); err != nil {
		t.Fatal(err)
	}
	f.scan(queued)
	subs, err := f.st.ListSubscriptions(ctx, "a")
	if err != nil || len(subs) != 2 || subs[0].CreatedSeq != queued-1 || subs[1].CreatedSeq != queued {
		t.Fatalf("restart: %+v %v", subs, err)
	}
}

func TestWatchKeepsOtherMaskedBacklog(t *testing.T) {
	f := newWatchFixture(t)
	f.tool("aed_watch", `{"subscribe":[{"filter":"bus/x","wake":true}],"mask_non_irq":true}`)
	queued := f.emit("")
	f.tool("aed_watch", wakeBus)
	f.scan()
	f.tool("aed_watch", `{"mask_non_irq":false}`)
	f.inbox(false, queued)
	f.scan(queued)
}

func TestRenderKernelFrameOrientationIncludesSyscallHints(t *testing.T) {
	out := renderKernelFrame(frameData{
		Agent:      store.Agent{ID: "worker", WorktreePath: "/repo/.aed/worktrees/worker", MaxTurns: 8},
		TurnNumber: 1,
		SeqNow:     1,
		MaxTTL:     8,
	})
	for _, want := range []string{"without reading schema files", "emit?:{topic,payload}", "literal aed_ prefix", "exports", "HEAD SHA"} {
		if !slices.Contains([]bool{true}, containsSubstr(out, want)) {
			t.Fatalf("orientation missing %q:\n%s", want, out)
		}
	}
}

func containsSubstr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
