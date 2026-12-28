package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
)

func TestFinishRollbackAndExactCharge(t *testing.T) {
	c := t.Context()
	path := filepath.Join(t.TempDir(), "db")
	s, e := Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	must := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	must(s.UpsertAgent(c, Agent{ID: "a", State: "running", MaxTurns: 2}))
	tr, e := s.StartTurn(c, "a", nil, 8, nil)
	must(e)
	if e = s.AllocateTurns(c, "a", 2); e == nil {
		t.Error("spent the in-flight turn twice")
	}
	other := tr.ID + 1
	for key, id := range map[string]*int64{"mine": &tr.ID, "other": &other} {
		_, ok, e := s.AcquireLease(c, key, "a", "turn", id, 0, time.Now().UnixMilli())
		must(e)
		if !ok {
			t.Fatal(key)
		}
	}
	_, e = s.ForceSetMaster(c, "a")
	must(e)
	_, e = s.wdb.Exec("CREATE TRIGGER abort_release BEFORE UPDATE ON leases BEGIN SELECT RAISE(ABORT,'fault');END")
	must(e)
	end := func() error { _, err := s.EndTurn(c, tr.ID, nil, 5, 2, 4, "end_turn"); return err }
	if end() == nil {
		t.Fatal("injected failure ignored")
	}
	a, e := s.GetAgent(c, "a")
	must(e)
	tr, e = s.GetTurn(c, tr.ID)
	must(e)
	if tr.Status != "running" || a.TurnsUsed != 0 || a.ContextTokensEst != 0 {
		t.Fatal(tr, a)
	}
	_, e = s.wdb.Exec("DROP TRIGGER abort_release")
	must(e)
	must(end())
	if end() == nil {
		t.Fatal("second completion")
	}
	a, e = s.GetAgent(c, "a")
	must(e)
	if a.TurnsUsed != 1 || a.ContextTokensEst != 9 || a.State != "idle" {
		t.Fatal(a)
	}
	for key, want := range map[string]string{"mine": "", "other": "a", "role/master": "a"} {
		l, e := s.GetLease(c, key)
		must(e)
		if l.Holder != want {
			t.Fatal(l)
		}
	}
}
func TestCrashChargesOnce(t *testing.T) {
	c := t.Context()
	p := filepath.Join(t.TempDir(), "d")
	s, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.UpsertAgent(c, Agent{ID: "a", MaxTurns: 2, State: "running"}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.StartTurn(c, "a", nil, 8, nil); e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	for boot := 1; boot <= 2; boot++ {
		s, e = Open(p)
		if e != nil {
			t.Fatal(e)
		}
		affected, err := s.MarkInterruptedRunningTurns(c)
		if err != nil {
			t.Fatal(err)
		}
		a, e := s.GetAgent(c, "a")
		if e != nil || a.TurnsUsed != 1 || len(affected) != 2-boot {
			t.Fatalf("boot %d: agent=%+v affected=%v err=%v", boot, a, affected, e)
		}
		if e = s.Close(); e != nil {
			t.Fatal(e)
		}
	}
}

func TestExpiryRefundAndWaitAtomic(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	must := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	at := int64(1)
	for _, a := range []Agent{{ID: "a", State: "idle", MaxTurns: 10}, {ID: "b", ParentID: "a", State: "idle", MaxTurns: 4, ExpiresAt: &at}, {ID: "c", ParentID: "b", State: "idle", MaxTurns: 6, TurnsUsed: 1, ExpiresAt: &at}} {
		must(s.UpsertAgent(c, a))
	}
	must(s.CreateWait(c, Wait{ID: "w", AgentID: "b"}))
	_, e = s.wdb.Exec("CREATE TRIGGER abort_refund BEFORE UPDATE OF max_turns ON agents BEGIN SELECT RAISE(ABORT,'fail');END")
	must(e)
	if _, e = s.ExpireChild(c, "b", 2); e == nil {
		t.Fatal("refund failure ignored")
	}
	waits, e := s.ListArmedWaits(c, "b")
	must(e)
	if len(waits) != 1 {
		t.Fatal(waits)
	}
	_, e = s.wdb.Exec("DROP TRIGGER abort_refund")
	must(e)
	ok, e := s.ExpireChild(c, "b", 2)
	must(e)
	if !ok {
		t.Fatal("not retired")
	}
	waits, e = s.ListArmedWaits(c, "b")
	must(e)
	if len(waits) != 0 {
		t.Fatal(waits)
	}
	done := make(chan error, 3)
	for range 2 {
		go func() { _, e := s.ExpireChild(c, "c", 2); done <- e }()
	}
	go func() { done <- s.AdjustStaticTurnLimits(c, map[string]int{"a": 3}) }()
	for range 3 {
		must(<-done)
	}
	a, e := s.GetAgent(c, "a")
	must(e)
	if a.MaxTurns != 22 {
		t.Fatal(a)
	}
	if ok, e = s.ExpireChild(c, "a", 2); ok || e != nil {
		t.Fatal(ok, e)
	}
}

func TestTransferMustPreserveExpiry(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	for _, id := range []string{"a", "b"} {
		if e = s.UpsertAgent(c, Agent{ID: id, State: "idle", MaxTurns: 5}); e != nil {
			t.Fatal(e)
		}
	}
	if _, _, e = s.AcquireLease(c, "old", "a", "ttl", nil, 1, 1); e != nil {
		t.Fatal(e)
	}
	if _, e = s.TransferLease(c, "old", "a", "b"); e != ErrStaleLease {
		t.Error("expired transfer", e)
	}
	a, e := s.StartTurn(c, "a", nil, 8, nil)
	if e != nil {
		t.Fatal(e)
	}
	b, e := s.StartTurn(c, "b", nil, 8, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.AcquireLease(c, "device", "a", "turn", &a.ID, 0, nowMS()); e != nil {
		t.Fatal(e)
	}
	if _, e = s.TransferLease(c, "device", "a", "b"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.EndTurn(c, a.ID, nil, 0, 0, 0, "end_turn"); e != nil {
		t.Fatal(e)
	}
	if l, e := s.GetLease(c, "device"); e != nil || l.Holder != "b" {
		t.Fatal(l, e)
	}
	if _, e = s.EndTurn(c, b.ID, nil, 0, 0, 0, "end_turn"); e != nil {
		t.Fatal(e)
	}
	if l, e := s.GetLease(c, "device"); e != nil || l.Holder != "" {
		t.Fatal("leaked transfer", l, e)
	}
}

func TestActiveObligationOrdering(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	for i, status := range []string{"claimed", "resolved", "open", "blocked", "cancelled", "open"} {
		id := string(rune('a' + i))
		owner := "arch"
		if i == 5 {
			owner = "other"
		}
		if e = s.OpenObligation(c, Obligation{ID: id, Issuer: owner, Assignee: "w", Status: status, CreatedSeq: int64(i + 1)}); e != nil {
			t.Fatal(e)
		}
	}
	for party, want := range map[string]string{"": "cfa", "arch": "ac", "w": "acf", "missing": ""} {
		rows, e := s.ActiveObligations(c, party)
		if e != nil {
			t.Fatal(e)
		}
		got := ""
		for _, o := range rows {
			got += o.ID
		}
		if got != want {
			t.Fatal(party, got)
		}
	}
}

func TestRegistrationRollbackAndWatchBoundary(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	a := Agent{ID: "a", State: "stopped", MaxTurns: 10}
	sub := config.SubscriptionConfig{Filter: "bus/#", Wake: true}
	if _, e = s.wdb.Exec("CREATE TRIGGER fail_watch BEFORE INSERT ON subscriptions BEGIN SELECT RAISE(ABORT,'watch');END"); e != nil {
		t.Fatal(e)
	}
	if e = s.UpsertAgent(c, a, sub); e == nil {
		t.Fatal("ignored failed subscription")
	}
	if _, e = s.GetAgent(c, "a"); e != ErrNotFound {
		t.Fatal(e)
	}
	if _, e = s.wdb.Exec("DROP TRIGGER fail_watch"); e != nil {
		t.Fatal(e)
	}
	if e = s.UpsertAgent(c, a, sub); e != nil {
		t.Fatal(e)
	}
	if _, e = s.InsertEvent(c, Event{Topic: "bus/x", Sender: "ext:ci", GroundingTTL: 8}); e != nil {
		t.Fatal(e)
	}
	if e = s.UpsertAgent(c, a, sub); e != nil {
		t.Fatal(e)
	}
	subs, e := s.ListSubscriptions(c, "a")
	if e != nil || len(subs) != 1 || subs[0].WakeSinceSeq == nil || *subs[0].WakeSinceSeq != 0 {
		t.Fatal(subs, e)
	}
}

func TestChildActivationRechecksLastSlot(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	if e = s.UpsertAgent(c, Agent{ID: "p", State: "running", MaxTurns: 10, Capabilities: []string{"spawn:max_children=1"}}); e != nil {
		t.Fatal(e)
	}
	// Both callers finished preflight before either adapter became ready.
	for _, id := range []string{"one", "two"} {
		if e = s.UpsertAgent(c, Agent{ID: id, ParentID: "p", State: "stopped", MaxTurns: 1}); e != nil {
			t.Fatal(e)
		}
	}
	if e = s.ActivateAgent(c, "one", "session1", "", false); e != nil {
		t.Fatal(e)
	}
	if e = s.ActivateAgent(c, "two", "session2", "", false); e == nil {
		t.Fatal("two live children in one slot")
	}
}
