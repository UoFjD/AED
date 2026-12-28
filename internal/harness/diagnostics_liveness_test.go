package harness

import "testing"

func TestAdapterDiagnosticsPromptLivenessLifecycle(t *testing.T) {
	d := &adapterDiagnostics{}

	d.beginPrompt(7, 1000)
	s := d.snapshot()
	if s.ActiveTurnID != 7 || s.PromptStartedAt != 1000 || s.LastUpdateAt != 0 {
		t.Fatalf("after beginPrompt: %+v", s)
	}

	// Updates from a different turn must not leak into the active prompt.
	d.noteUpdate(8, 1500)
	if s = d.snapshot(); s.LastUpdateAt != 0 {
		t.Fatalf("mismatched update leaked: %+v", s)
	}

	d.noteUpdate(7, 1600)
	if s = d.snapshot(); s.LastUpdateAt != 1600 {
		t.Fatalf("matching update not recorded: %+v", s)
	}

	// Ending a different turn must not clear the active prompt.
	d.endPrompt(8)
	if s = d.snapshot(); s.ActiveTurnID != 7 || s.PromptStartedAt != 1000 || s.LastUpdateAt != 1600 {
		t.Fatalf("mismatched endPrompt cleared state: %+v", s)
	}

	d.endPrompt(7)
	if s = d.snapshot(); s.ActiveTurnID != 0 || s.PromptStartedAt != 0 || s.LastUpdateAt != 0 {
		t.Fatalf("after endPrompt: %+v", s)
	}

	// Starting a new turn resets any stale update timestamp.
	d.beginPrompt(8, 2000)
	d.endPrompt(7)
	if s = d.snapshot(); s.ActiveTurnID != 8 || s.PromptStartedAt != 2000 || s.LastUpdateAt != 0 {
		t.Fatalf("after beginPrompt next turn: %+v", s)
	}
}
