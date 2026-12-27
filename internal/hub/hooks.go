package hub

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"strconv"
	"strings"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/aed-runtime/aed/internal/config"
)

type spineHook struct {
	mqtt.HookBase
	hub *Hub
}

func (h *spineHook) ID() string { return "aed-spine" }

func (h *spineHook) Provides(b byte) bool {
	return bytes.Contains([]byte{
		mqtt.OnConnectAuthenticate,
		mqtt.OnACLCheck,
		mqtt.OnPublish,
	}, []byte{b})
}

func (h *spineHook) OnConnectAuthenticate(cl *mqtt.Client, pk packets.Packet) bool {
	if cl.Net.Inline {
		return true
	}
	switch cl.Net.Listener {
	case "unix":
		return true
	case "tcp":
		if h.hub.token == "" {
			return false
		}
		return subtle.ConstantTimeCompare(pk.Connect.Password, []byte(h.hub.token)) == 1
	default:
		return false
	}
}

func (h *spineHook) OnACLCheck(cl *mqtt.Client, topic string, write bool) bool {
	if cl.Net.Inline {
		return true
	}
	if !write {
		return true
	}
	if topic == "sys" || strings.HasPrefix(topic, "sys/") {
		return false
	}
	allowed := []string{"bus/#", "inbox/#", "human/reply/#", "irq/#"}
	for _, f := range allowed {
		if config.TopicMatch(f, topic) {
			return true
		}
	}
	return false
}

func externalPrincipal(cl *mqtt.Client) string {
	user := strings.TrimSpace(string(cl.Properties.Username))
	if user != "" {
		return "ext:" + user
	}
	if cl.ID != "" {
		return "ext:" + cl.ID
	}
	return "ext:local"
}

func normalizePayloadJSON(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "{}"
	}
	if json.Valid(trimmed) {
		return string(trimmed)
	}
	b, _ := json.Marshal(string(raw))
	return string(b)
}

func (h *spineHook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	if cl.Net.Inline {
		return pk, nil
	}
	sender := externalPrincipal(cl)
	res, err := h.hub.ingressInternal(context.Background(), IngressRequest{
		Topic:       pk.TopicName,
		Sender:      sender,
		PayloadJSON: normalizePayloadJSON(pk.Payload),
		RawWire:     pk.Payload,
	}, true)
	if err != nil {
		return pk, packets.ErrRejectPacket
	}
	pk.Properties.User = append(pk.Properties.User,
		packets.UserProperty{Key: "aed-seq", Val: strconv.FormatInt(res.Event.Seq, 10)},
		packets.UserProperty{Key: "aed-sender", Val: res.Event.Sender},
		packets.UserProperty{Key: "aed-ttl", Val: strconv.Itoa(res.Event.GroundingTTL)},
	)
	return pk, nil
}
