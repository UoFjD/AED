package config

import (
	"fmt"
	"strconv"
	"strings"
)

// TopicMatch checks whether an MQTT topic matches a topic filter supporting '+' and '#'.
func TopicMatch(filter, topic string) bool {
	if filter == "" || topic == "" {
		return false
	}
	if filter == "#" || filter == "*" {
		return true
	}
	fParts := strings.Split(filter, "/")
	tParts := strings.Split(topic, "/")

	for i := 0; i < len(fParts); i++ {
		fp := fParts[i]
		if fp == "#" {
			return i == len(fParts)-1
		}
		if i >= len(tParts) {
			return false
		}
		if fp != "+" && fp != tParts[i] {
			return false
		}
	}
	if len(tParts) == len(fParts) {
		return true
	}
	// Handle parent-level match for trailing "/#", e.g. filter "bus/#" matching topic "bus".
	if len(fParts) == len(tParts)+1 && fParts[len(fParts)-1] == "#" {
		return true
	}
	return false
}

// TopicFilterSubset returns true if every topic matched by child is also matched by parent.
func TopicFilterSubset(parent, child string) bool {
	if parent == "" || child == "" {
		return false
	}
	if parent == "#" || parent == "*" {
		return true
	}
	if child == "#" || child == "*" {
		return false
	}
	pParts := strings.Split(parent, "/")
	cParts := strings.Split(child, "/")

	for i := 0; i < len(pParts); i++ {
		pp := pParts[i]
		if pp == "#" {
			return i == len(pParts)-1
		}
		if i >= len(cParts) {
			// parent has more required segments; only valid if next parent segment is '#'
			return i == len(pParts)-1 && pp == "#"
		}
		cp := cParts[i]
		if cp == "#" {
			// child matches arbitrary depth from i, while parent does not end in '#' at i.
			return false
		}
		if pp == "+" {
			continue
		}
		if cp == "+" || pp != cp {
			return false
		}
	}
	if len(cParts) == len(pParts) {
		return true
	}
	return len(pParts) == len(cParts)+1 && pParts[len(pParts)-1] == "#"
}

// MatchPrincipal matches simple wildcard principal specs like "ext:*" or exact names.
func MatchPrincipal(pattern, principal string) bool {
	if pattern == "*" || pattern == principal {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(principal, strings.TrimSuffix(pattern, "*"))
	}
	return false
}

// HasCapability checks whether caps authorize a required capability string such as:
//   - "emit:bus/rtl/lsu"
//   - "sub:bus/#"
//   - "wake:inbox/lsu"
//   - "slot:read:rtl/lsu"
//   - "slot:write:rtl/lsu"
//   - "obligation:open"
//   - "lease:lock/rtl/lsu"
//   - "inspect:transcript"
func HasCapability(caps []string, required string) bool {
	reqKind, reqVal := splitCap(required)
	for _, c := range caps {
		if c == "*" {
			return true
		}
		cKind, cVal := splitCap(c)
		if cKind != reqKind {
			continue
		}
		switch reqKind {
		case "emit", "sub", "wake", "slot:read", "slot:write", "lease":
			if cVal == "*" || cVal == "#" {
				return true
			}
			// If required is itself a filter (contains + or #), require filter subset;
			// otherwise treat required as a concrete topic/resource.
			if strings.ContainsAny(reqVal, "+#") {
				if TopicFilterSubset(cVal, reqVal) {
					return true
				}
			} else if TopicMatch(cVal, reqVal) {
				return true
			}
		case "obligation", "inspect":
			if cVal == "*" || cVal == reqVal {
				return true
			}
		default:
			if c == required {
				return true
			}
		}
	}
	return false
}

// ParseSpawnCap parses spawn capability rules from a capability list.
func ParseSpawnCap(caps []string) (allowed bool, forkOnly bool, maxChildren int) {
	for _, c := range caps {
		if !strings.HasPrefix(c, "spawn:") {
			continue
		}
		allowed = true
		opts := strings.TrimPrefix(c, "spawn:")
		if opts == "*" {
			return true, false, 16
		}
		for _, tok := range strings.Split(opts, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "fork_only" {
				forkOnly = true
			} else if strings.HasPrefix(tok, "max_children=") {
				n, err := strconv.Atoi(strings.TrimPrefix(tok, "max_children="))
				if err == nil && n > maxChildren {
					maxChildren = n
				}
			}
		}
		if maxChildren == 0 {
			maxChildren = 1
		}
		return allowed, forkOnly, maxChildren
	}
	return false, false, 0
}

// CapabilitiesSubset validates that every capability in childCaps is a subset of parentCaps.
func CapabilitiesSubset(parentCaps, childCaps []string) error {
	pSpawnOK, pForkOnly, pMaxCh := ParseSpawnCap(parentCaps)
	for _, cc := range childCaps {
		if strings.HasPrefix(cc, "spawn:") {
			if !pSpawnOK {
				return fmt.Errorf("[EPERM] capability %q not permitted by parent", cc)
			}
			_, cForkOnly, cMaxCh := ParseSpawnCap([]string{cc})
			if pForkOnly && !cForkOnly {
				return fmt.Errorf("[EPERM] child spawn capability %q must preserve fork_only", cc)
			}
			if cMaxCh > pMaxCh {
				return fmt.Errorf("[EPERM] child max_children=%d exceeds parent limit %d", cMaxCh, pMaxCh)
			}
			continue
		}
		if !HasCapability(parentCaps, cc) {
			return fmt.Errorf("[EPERM] capability %q is not a subset of parent capabilities", cc)
		}
	}
	return nil
}

func splitCap(c string) (kind, val string) {
	if strings.HasPrefix(c, "slot:read:") {
		return "slot:read", strings.TrimPrefix(c, "slot:read:")
	}
	if strings.HasPrefix(c, "slot:write:") {
		return "slot:write", strings.TrimPrefix(c, "slot:write:")
	}
	idx := strings.IndexByte(c, ':')
	if idx < 0 {
		return c, ""
	}
	return c[:idx], c[idx+1:]
}
