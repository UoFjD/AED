package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

type IngressRequest struct {
	Topic           string
	EffectiveTarget string
	Sender          string
	CallerAgentID   string
	CausationTurnID *int64
	CausationSeq    *int64
	GroundingTTL    *int
	FenceResource   string
	FenceEpoch      *int64
	ReplyTo         string
	GitAnchor       *store.GitAnchor
	PayloadJSON     string
	RawWire         []byte
	Retain          bool
}

type IngressResult struct {
	Event store.Event
}

type eventSub struct {
	id     int
	filter string
	ch     chan store.Event
}

type Hub struct {
	cfg      *config.Config
	store    *store.Store
	paths    config.Paths
	token    string
	broker   *mqtt.Server
	inlineCl *mqtt.Client

	mu        sync.RWMutex
	nextSubID int
	subs      map[int]*eventSub
	callbacks []func(store.Event)
	started   bool
}

func New(cfg *config.Config, st *store.Store, paths config.Paths) (*Hub, error) {
	token, err := loadOrCreateToken(paths.MQTTTokenFile)
	if err != nil {
		return nil, err
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := mqtt.New(&mqtt.Options{
		InlineClient: true,
		Logger:       logger,
	})
	h := &Hub{
		cfg:    cfg,
		store:  st,
		paths:  paths,
		token:  token,
		broker: srv,
		subs:   make(map[int]*eventSub),
	}
	if err := srv.AddHook(&spineHook{hub: h}, nil); err != nil {
		return nil, fmt.Errorf("add spine hook: %w", err)
	}
	return h, nil
}

func loadOrCreateToken(path string) (string, error) {
	if b, err := os.ReadFile(path); err == nil {
		t := strings.TrimSpace(string(b))
		if len(t) >= 16 {
			return t, nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(buf)
	if err := os.WriteFile(path, []byte(tok+"\n"), 0o600); err != nil {
		return "", err
	}
	return tok, nil
}

func (h *Hub) Token() string { return h.token }

func (h *Hub) Start(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.started {
		return nil
	}
	if h.cfg.MQTT.UnixSocket {
		ul, err := newUnixMQTTListener(h.paths.MQTTSock)
		if err != nil {
			return err
		}
		if err := h.broker.AddListener(ul); err != nil {
			return fmt.Errorf("add unix mqtt listener: %w", err)
		}
	}
	if h.cfg.MQTT.TCPListen != "" {
		tl := listeners.NewTCP(listeners.Config{
			ID:      "tcp",
			Address: h.cfg.MQTT.TCPListen,
		})
		if err := h.broker.AddListener(tl); err != nil {
			return fmt.Errorf("add tcp mqtt listener: %w", err)
		}
	}
	if err := h.broker.Serve(); err != nil {
		return fmt.Errorf("serve mqtt: %w", err)
	}
	h.inlineCl = h.broker.NewClient(nil, "inline", "aed-kernel-inline", true)
	h.started = true
	return nil
}

func (h *Hub) Close() error {
	h.mu.Lock()
	started := h.started
	h.started = false
	for id, sub := range h.subs {
		close(sub.ch)
		delete(h.subs, id)
	}
	h.mu.Unlock()

	if started && h.broker != nil {
		_ = h.broker.Close()
	}
	if h.cfg.MQTT.UnixSocket && h.paths.MQTTSock != "" {
		_ = os.Remove(h.paths.MQTTSock)
	}
	return nil
}

func (h *Hub) OnIngressEvent(fn func(store.Event)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.callbacks = append(h.callbacks, fn)
}

func (h *Hub) SubscribeEvents(filter string) (<-chan store.Event, func()) {
	h.mu.Lock()
	h.nextSubID++
	id := h.nextSubID
	sub := &eventSub{
		id:     id,
		filter: filter,
		ch:     make(chan store.Event, 128),
	}
	h.subs[id] = sub
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if s, ok := h.subs[id]; ok {
			close(s.ch)
			delete(h.subs, id)
		}
		h.mu.Unlock()
	}
	return sub.ch, cancel
}

func (h *Hub) isGroundingSender(sender string) bool {
	if strings.HasPrefix(sender, "human:") {
		return true
	}
	for _, pat := range h.cfg.MQTT.GroundingPrincipals {
		if config.MatchPrincipal(pat, sender) {
			return true
		}
	}
	return false
}

func (h *Hub) Ingress(ctx context.Context, req IngressRequest) (*IngressResult, error) {
	return h.ingressInternal(ctx, req, false)
}

func (h *Hub) ingressInternal(ctx context.Context, req IngressRequest, skipOriginalBrokerBroadcast bool) (*IngressResult, error) {
	if req.Topic == "" {
		return nil, fmt.Errorf("[EINVAL] topic is required")
	}

	// Fencing epoch check when requested
	if req.FenceResource != "" || req.FenceEpoch != nil {
		if req.FenceResource == "" || req.FenceEpoch == nil {
			return nil, fmt.Errorf("[EINVAL] fence_resource and fence_epoch must both be provided")
		}
		lease, err := h.store.GetLease(ctx, req.FenceResource)
		if err != nil {
			return nil, fmt.Errorf("[ESTALE] lease %q not found", req.FenceResource)
		}
		if lease.Holder != req.CallerAgentID || lease.Epoch != *req.FenceEpoch {
			return nil, fmt.Errorf("[ESTALE] fence mismatch on %q: holder=%q epoch=%d", req.FenceResource, lease.Holder, lease.Epoch)
		}
	}

	// Grounding TTL calculation
	ttl := 0
	if req.GroundingTTL != nil {
		ttl = *req.GroundingTTL
		if ttl < 0 {
			ttl = 0
		}
	} else if h.isGroundingSender(req.Sender) {
		ttl = h.cfg.Instance.MaxGroundingTTL
	}

	// Resolve effective_target for inbox/master and inbox/<agent_id>
	effectiveTarget := req.EffectiveTarget
	forwardMasterTopic := ""
	if req.Topic == "inbox/master" {
		if lease, err := h.store.GetLease(ctx, "role/master"); err == nil && lease.Holder != "" {
			effectiveTarget = lease.Holder
			forwardMasterTopic = "inbox/" + lease.Holder
		}
	} else if effectiveTarget == "" && strings.HasPrefix(req.Topic, "inbox/") {
		rest := strings.TrimPrefix(req.Topic, "inbox/")
		if rest != "" && !strings.Contains(rest, "/") {
			effectiveTarget = rest
		}
	}

	payloadJSON := req.PayloadJSON
	if payloadJSON == "" {
		payloadJSON = "{}"
	}

	ev, err := h.store.InsertEvent(ctx, store.Event{
		Topic:           req.Topic,
		EffectiveTarget: effectiveTarget,
		Sender:          req.Sender,
		CausationTurnID: req.CausationTurnID,
		CausationSeq:    req.CausationSeq,
		GroundingTTL:    ttl,
		FenceEpoch:      req.FenceEpoch,
		ReplyTo:         req.ReplyTo,
		GitAnchor:       req.GitAnchor,
		PayloadJSON:     payloadJSON,
	})
	if err != nil {
		return nil, fmt.Errorf("persist event: %w", err)
	}

	wire := req.RawWire
	if len(wire) == 0 {
		wire = []byte(ev.PayloadJSON)
	}
	userProps := []packets.UserProperty{
		{Key: "aed-seq", Val: strconv.FormatInt(ev.Seq, 10)},
		{Key: "aed-sender", Val: ev.Sender},
		{Key: "aed-ttl", Val: strconv.Itoa(ev.GroundingTTL)},
	}
	if ev.EffectiveTarget != "" {
		userProps = append(userProps, packets.UserProperty{Key: "aed-target", Val: ev.EffectiveTarget})
	}

	if !skipOriginalBrokerBroadcast {
		_ = h.inject(ev.Topic, wire, req.Retain, userProps)
	}
	if forwardMasterTopic != "" && forwardMasterTopic != ev.Topic {
		_ = h.inject(forwardMasterTopic, wire, false, userProps)
	}

	h.notify(*ev)
	return &IngressResult{Event: *ev}, nil
}

func (h *Hub) inject(topic string, payload []byte, retain bool, userProps []packets.UserProperty) error {
	h.mu.RLock()
	cl := h.inlineCl
	started := h.started
	h.mu.RUnlock()
	if !started || cl == nil {
		return nil
	}
	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{
			Type:   packets.Publish,
			Retain: retain,
			Qos:    0,
		},
		ProtocolVersion: 5,
		TopicName:       topic,
		Payload:         payload,
		Properties: packets.Properties{
			User: userProps,
		},
	}
	return h.broker.InjectPacket(cl, pk)
}

func (h *Hub) PublishStateRetained(agentID string, payload []byte) error {
	return h.inject("sys/agent/"+agentID+"/state", payload, true, nil)
}

func (h *Hub) PublishRetained(topic string, payload []byte) error {
	return h.inject(topic, payload, true, nil)
}

func (h *Hub) ClearRetained(topic string) error {
	return h.inject(topic, nil, true, nil)
}

func (h *Hub) notify(ev store.Event) {
	h.mu.RLock()
	cbs := append([]func(store.Event){}, h.callbacks...)
	subs := make([]*eventSub, 0, len(h.subs))
	for _, s := range h.subs {
		subs = append(subs, s)
	}
	h.mu.RUnlock()

	for _, s := range subs {
		if s.filter == "" || s.filter == "#" || config.TopicMatch(s.filter, ev.Topic) {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
	for _, cb := range cbs {
		cb(ev)
	}
}
