package reconcile

import (
	"fmt"
	"strings"
	"time"

	"github.com/aed-runtime/aed/internal/store"
)

type frameData struct {
	Agent            store.Agent
	Instructions     string
	TurnNumber       int
	SeqNow           int64
	InheritedTTL     int
	MaxTTL           int
	Git              *store.GitAnchor
	WakeType         string // "await_triggered" | "await_timeout" | "subscription" | "human_prompt" | "shock"
	WaitID           string
	Events           []store.Event
	HumanPrompt      string
	ActiveObls       []store.Obligation
	ActiveLeases     []store.Lease
	UnreadPassive    int
	RecoveryFromTurn int64
	NeedsOrientation bool
}

func renderKernelFrame(d frameData) string {
	var b strings.Builder

	if d.TurnNumber == 1 || d.NeedsOrientation {
		b.WriteString(fmt.Sprintf("<aed-kernel-orientation agent=%q worktree=%q>\n", d.Agent.ID, d.Agent.WorktreePath))
		if d.Instructions != "" {
			b.WriteString("Role instructions: " + d.Instructions + "\n")
		}
		b.WriteString("Capabilities: " + strings.Join(d.Agent.Capabilities, ", ") + "\n")
		b.WriteString("Kernel rules:\n")
		b.WriteString("- AED MCP tools (aed_slot, aed_obligation, aed_await, aed_emit, aed_inspect, aed_watch, aed_lease) may be exposed directly or under your client's MCP namespace (e.g. tools.aed.*).\n")
		b.WriteString("- Never poll with shell sleep loops. Call aed_await(...) and finish your turn cleanly; the kernel will wake you when predicates hold. Pass since_seq=<seq> (from aed_emit) to avoid matching earlier events in the same turn.\n")
		b.WriteString("- Before resolving an obligation with require_clean_git=true, git add & git commit all changes in your worktree. aed_obligation(action=\"resolve\", id=..., result={\"summary\":\"...\"}) automatically records the git commit anchor (branch + HEAD SHA).\n")
		b.WriteString("- Use aed_inspect('aed://...') for shared slots, obligations, inbox history, file touches, and peer transcripts.\n")
		b.WriteString("</aed-kernel-orientation>\n\n")
	}

	turnsLeft := d.Agent.MaxTurns - d.Agent.TurnsUsed
	if turnsLeft < 0 {
		turnsLeft = 0
	}
	b.WriteString(fmt.Sprintf(`<aed-kernel-frame agent="%s" turn="%d" seq_now="%d" grounding_ttl="%d/%d" turns_left="%d/%d">`+"\n",
		d.Agent.ID, d.TurnNumber, d.SeqNow, d.InheritedTTL, d.MaxTTL, turnsLeft, d.Agent.MaxTurns))

	if d.Git != nil {
		b.WriteString(fmt.Sprintf(`  <git branch="%s" head="%s" dirty="%d" worktree="%s"/>`+"\n",
			d.Git.Branch, d.Git.HeadSHA, d.Git.DirtyCount, d.Git.Cwd))
	}
	if d.RecoveryFromTurn > 0 {
		b.WriteString(fmt.Sprintf(`  <recovery-notice previous_turn="%d" hint="Session was rebuilt after crash; inspect aed://transcript/%s if needed"/>`+"\n",
			d.RecoveryFromTurn, d.Agent.ID))
	}

	if d.WaitID != "" {
		b.WriteString(fmt.Sprintf(`  <wake-reason type="%s" wait_id="%s">`+"\n", d.WakeType, d.WaitID))
	} else {
		b.WriteString(fmt.Sprintf(`  <wake-reason type="%s">`+"\n", d.WakeType))
	}
	for _, ev := range d.Events {
		b.WriteString(fmt.Sprintf(`    <event seq="%d" topic="%s" sender="%s">%s</event>`+"\n",
			ev.Seq, ev.Topic, ev.Sender, ev.PayloadJSON))
	}
	if d.HumanPrompt != "" {
		b.WriteString("    <human-prompt>" + d.HumanPrompt + "</human-prompt>\n")
	}
	b.WriteString("  </wake-reason>\n")

	if len(d.ActiveObls) > 0 {
		b.WriteString("  <active-obligations>\n")
		for _, o := range d.ActiveObls {
			b.WriteString(fmt.Sprintf(`    <obl id="%s" status="%s" issuer="%s" assignee="%s" title="%s"/>`+"\n",
				o.ID, o.Status, o.Issuer, o.Assignee, strings.ReplaceAll(o.Title, `"`, `'`)))
		}
		b.WriteString("  </active-obligations>\n")
	}

	if len(d.ActiveLeases) > 0 {
		now := time.Now().UnixMilli()
		b.WriteString("  <active-leases>\n")
		for _, l := range d.ActiveLeases {
			rem := "manual"
			if l.ExpiresAt != nil {
				sec := (*l.ExpiresAt - now) / 1000
				if sec < 0 {
					sec = 0
				}
				rem = fmt.Sprintf("%ds", sec)
			} else if l.Scope == "turn" {
				rem = "turn"
			}
			b.WriteString(fmt.Sprintf(`    <lease resource="%s" epoch="%d" scope="%s" remaining="%s"/>`+"\n",
				l.Resource, l.Epoch, l.Scope, rem))
		}
		b.WriteString("  </active-leases>\n")
	}

	b.WriteString(fmt.Sprintf(`  <passive-inbox unread="%d" hint="Call aed_inspect('aed://inbox') if needed"/>`+"\n", d.UnreadPassive))
	b.WriteString("</aed-kernel-frame>")

	if d.HumanPrompt != "" {
		b.WriteString("\n\n" + d.HumanPrompt)
	}
	return b.String()
}
