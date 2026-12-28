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
	if filter == "*" {
		filter = "#"
	}
	// [MQTT-4.7.1-1] [MQTT-4.7.1-2]: root wildcards do not match '$'-prefixed topics.
	if strings.HasPrefix(topic, "$") && (strings.HasPrefix(filter, "#") || strings.HasPrefix(filter, "+")) {
		return false
	}
	if filter == "#" {
		return true
	}
	fParts := strings.Split(filter, "/")
	tParts := strings.Split(topic, "/")

	for i := 0; i < len(fParts); i++ {
		fp := fParts[i]
		if fp == "#" {
			if i != len(fParts)-1 {
				return false
			}
			// Mochi's TopicsIndex does not match the parent level for a
			// trailing "+/#" when the last topic level was matched by '+'.
			if i == len(tParts) && fParts[i-1] == "+" {
				return false
			}
			return true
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
	if parent == "*" {
		parent = "#"
	}
	if child == "*" {
		child = "#"
	}
	pParts := strings.Split(parent, "/")
	cParts := strings.Split(child, "/")

	// [MQTT-4.7.1-1] [MQTT-4.7.1-2]: a root wildcard parent cannot match the
	// '$'-prefixed topics matched by a child with a literal '$' first level.
	if strings.HasPrefix(cParts[0], "$") && (pParts[0] == "#" || pParts[0] == "+") {
		return false
	}
	if parent == "#" {
		return true
	}
	if child == "#" {
		return false
	}
	if !topicPartsSubset(pParts, cParts) {
		return false
	}
	// Mochi's TopicsIndex does not match a trailing "+/#" against topics
	// ending at that '+' level. A child must not match those excluded topics.
	if len(pParts) >= 2 && pParts[len(pParts)-2] == "+" && pParts[len(pParts)-1] == "#" {
		m := len(pParts) - 1
		childQuirk := len(cParts) >= 2 && cParts[len(cParts)-2] == "+" && cParts[len(cParts)-1] == "#"
		if !(childQuirk && len(cParts)-1 == m) && childCanMatchLength(cParts, pParts[:m]) {
			return false
		}
	}
	return true
}

func topicPartsSubset(pParts, cParts []string) bool {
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

// childCanMatchLength reports whether the standard child filter can match a
// topic with len(prefix) levels matching prefix.
func childCanMatchLength(cParts, prefix []string) bool {
	m := len(prefix)
	if len(cParts) > 0 && cParts[len(cParts)-1] == "#" {
		cPrefix := cParts[:len(cParts)-1]
		if len(cPrefix) > m {
			return false
		}
		return filterPartsCompatible(cPrefix, prefix[:len(cPrefix)])
	}
	if len(cParts) != m {
		return false
	}
	return filterPartsCompatible(cParts, prefix)
}

func filterPartsCompatible(a, b []string) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] == "+" && b[i] == "+" {
			continue
		}
		if a[i] == "+" || b[i] == "+" {
			other := a[i]
			if a[i] == "+" {
				other = b[i]
			}
			if i == 0 && strings.HasPrefix(other, "$") {
				return false
			}
			continue
		}
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
			// If required is itself a filter (contains + or #), require filter subset;
			// otherwise treat required as a concrete topic/resource.
			if reqVal == "*" || strings.ContainsAny(reqVal, "+#") {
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
