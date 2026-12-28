package store

import (
	"path/filepath"
	"testing"
)

func TestPivotFailureRollsBackLease(t *testing.T) {
	s, e := Open(filepath.Join(t.TempDir(), "db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := t.Context()
	if _, e = s.ForceSetMaster(c, "arch"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.wdb.Exec("CREATE TRIGGER fail_history BEFORE UPDATE ON instance_meta BEGIN SELECT RAISE(ABORT,'history'); END"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.ForceSetMaster(c, "other"); e == nil {
		t.Fatal("accepted pivot without history")
	}
	l, e := s.GetLease(c, "role/master")
	if e != nil || l.Holder != "arch" || l.Epoch != 1 {
		t.Fatal(l, e)
	}
}
