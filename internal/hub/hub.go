package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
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
	slotMu   sync.Mutex // Serialize CAS through retained publication so older snapshots cannot overtake newer ones.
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
	if h.started {
		h.mu.Unlock()
		return nil
	}
	if h.cfg.MQTT.UnixSocket {
		ul, err := newUnixMQTTListener(h.paths.MQTTSock)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		if err := h.broker.AddListener(ul); err != nil {
			h.mu.Unlock()
			return fmt.Errorf("add unix mqtt listener: %w", err)
		}
	}
	if h.cfg.MQTT.TCPListen != "" {
		tl := listeners.NewTCP(listeners.Config{
			ID:      "tcp",
			Address: h.cfg.MQTT.TCPListen,
		})
		if err := h.broker.AddListener(tl); err != nil {
			h.mu.Unlock()
			return fmt.Errorf("add tcp mqtt listener: %w", err)
		}
	}
	if err := h.broker.Serve(); err != nil {
		h.mu.Unlock()
		return fmt.Errorf("serve mqtt: %w", err)
	}
	h.inlineCl = h.broker.NewClient(nil, "inline", "aed-kernel-inline", true)
	h.started = true
	h.mu.Unlock()

	if err := h.restoreRetained(ctx); err != nil {
		h.mu.Lock()
		h.started = false
		h.mu.Unlock()
		_ = h.broker.Close()
		return err
	}
	return nil
}

func (h *Hub) restoreRetained(ctx context.Context) error {
	slots, err := h.store.ListSlots(ctx)
	if err != nil {
		return fmt.Errorf("restore retained slots: %w", err)
	}
	for _, sl := range slots {
		topic := "sys/slot/" + sl.Key
		payload, err := json.Marshal(sl)
		if err != nil {
			log.Printf("hub: retained snapshot encode failed topic=%q error=%v", topic, err)
			continue
		}
		if err := h.PublishRetained(topic, payload); err != nil {
			log.Printf("hub: mqtt retained broadcast failed topic=%q error=%v", topic, err)
		}
	}

	lease, err := h.store.GetLease(ctx, "role/master")
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("restore retained master: %w", err)
	}
	if err == nil && lease.Holder != "" {
		payload, _ := json.Marshal(map[string]any{"holder": lease.Holder, "epoch": lease.Epoch})
		if err := h.PublishRetained("sys/instance/master", payload); err != nil {
			log.Printf("hub: mqtt retained broadcast failed topic=%q error=%v", "sys/instance/master", err)
		}
	}

	agents, err := h.store.ListAgents(ctx)
	if err != nil {
		return fmt.Errorf("restore retained agents: %w", err)
	}
	for _, ag := range agents {
		turns, err := h.store.ListTurns(ctx, ag.ID, 1)
		if err != nil {
			return fmt.Errorf("restore retained agent %q turns: %w", ag.ID, err)
		}
		var turnID int64
		if len(turns) > 0 {
			turnID = turns[0].ID
		}
		payload, err := json.Marshal(map[string]any{
			"agent":              ag.ID,
			"state":              ag.State,
			"turn_id":            turnID,
			"context_tokens_est": ag.ContextTokensEst,
		})
		if err != nil {
			log.Printf("hub: retained snapshot encode failed topic=%q error=%v", "sys/agent/"+ag.ID+"/state", err)
			continue
		}
		if err := h.PublishStateRetained(ag.ID, payload); err != nil {
			log.Printf("hub: mqtt retained broadcast failed topic=%q error=%v", "sys/agent/"+ag.ID+"/state", err)
		}
	}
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

// OnIngressEvent registers a callback that runs synchronously on the ingress
// goroutine after the event is durably committed (and after the MQTT
// broadcast attempt), with h.mu released. Callbacks run in registration order,
// may be invoked concurrently by concurrent ingress calls, and may call Hub
// methods or read the committed event back. A slow callback blocks its ingress
// caller, so callbacks should stay nonblocking.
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

func (h *Hub) prepareIngress(ctx context.Context, req IngressRequest) (store.Event, string, error) {
	if req.Topic == "" {
		return store.Event{}, "", fmt.Errorf("[EINVAL] topic is required")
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

	return store.Event{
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
	}, forwardMasterTopic, nil
}

func (h *Hub) finishIngress(ev store.Event, req IngressRequest, forwardMasterTopic string, skipOriginalBrokerBroadcast bool) {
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
		if err := h.inject(ev.Topic, wire, req.Retain, userProps); err != nil {
			log.Printf("hub: mqtt broadcast failed seq=%d topic=%q error=%v", ev.Seq, ev.Topic, err)
		}
	}
	if forwardMasterTopic != "" && forwardMasterTopic != ev.Topic {
		if err := h.inject(forwardMasterTopic, wire, false, userProps); err != nil {
			log.Printf("hub: mqtt broadcast failed seq=%d topic=%q error=%v", ev.Seq, forwardMasterTopic, err)
		}
	}

	h.notify(ev)
}

func (h *Hub) ingressInternal(ctx context.Context, req IngressRequest, skipOriginalBrokerBroadcast bool) (*IngressResult, error) {
	ev, forwardMasterTopic, err := h.prepareIngress(ctx, req)
	if err != nil {
		return nil, err
	}
	inserted, err := h.store.InsertFencedEvent(ctx, ev, req.FenceResource, req.CallerAgentID)
	if err != nil {
		return nil, fmt.Errorf("persist event: %w", err)
	}
	h.finishIngress(*inserted, req, forwardMasterTopic, skipOriginalBrokerBroadcast)
	return &IngressResult{Event: *inserted}, nil
}

// IngressAndArmWait atomically persists the event and replacement wait in one
// SQLite transaction, broadcasting and notifying only after commit.
func (h *Hub) IngressAndArmWait(ctx context.Context, req IngressRequest, w store.Wait, armedAtOverride *int64) (*IngressResult, int64, error) {
	ev, forwardMasterTopic, err := h.prepareIngress(ctx, req)
	if err != nil {
		return nil, 0, err
	}
	inserted, armedAt, err := h.store.InsertFencedEventAndCreateWait(ctx, ev, req.FenceResource, req.CallerAgentID, w, armedAtOverride)
	if err != nil {
		return nil, 0, fmt.Errorf("persist event and wait: %w", err)
	}
	h.finishIngress(*inserted, req, forwardMasterTopic, false)
	return &IngressResult{Event: *inserted}, armedAt, nil
}

// OpenObligation atomically persists the obligation row and its event(s) in one
// SQLite transaction, broadcasting and notifying only after commit.
func (h *Hub) OpenObligation(ctx context.Context, o store.Obligation, req IngressRequest, extReq *IngressRequest) (*store.Obligation, *IngressResult, error) {
	ev, forwardMasterTopic, err := h.prepareIngress(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	events := []store.Event{ev}
	reqs := []IngressRequest{req}
	forwards := []string{forwardMasterTopic}
	if extReq != nil {
		extEv, extForward, err := h.prepareIngress(ctx, *extReq)
		if err != nil {
			return nil, nil, err
		}
		events = append(events, extEv)
		reqs = append(reqs, *extReq)
		forwards = append(forwards, extForward)
	}
	obl, inserted, err := h.store.OpenObligationWithEvents(ctx, o, events)
	if err != nil {
		return nil, nil, fmt.Errorf("persist obligation and events: %w", err)
	}
	for i, insertedEv := range inserted {
		h.finishIngress(*insertedEv, reqs[i], forwards[i], false)
	}
	return obl, &IngressResult{Event: *inserted[0]}, nil
}

// TransitionObligation atomically guards the obligation transition and persists
// its event in one SQLite transaction, broadcasting and notifying after commit.
func (h *Hub) TransitionObligation(ctx context.Context, id, expectedStatus, newStatus, resultJSON string, resolvedGit *store.GitAnchor, req IngressRequest) (*store.Obligation, *IngressResult, error) {
	ev, forwardMasterTopic, err := h.prepareIngress(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	obl, inserted, err := h.store.TransitionObligationWithEvent(ctx, id, expectedStatus, newStatus, resultJSON, resolvedGit, ev)
	if err != nil {
		return nil, nil, fmt.Errorf("persist obligation transition and event: %w", err)
	}
	h.finishIngress(*inserted, req, forwardMasterTopic, false)
	return obl, &IngressResult{Event: *inserted}, nil
}

// UpsertSlotCAS atomically applies the slot CAS and persists its updated event
// in one SQLite transaction; retained snapshot and broadcast/notify happen only
// after commit.
func (h *Hub) UpsertSlotCAS(ctx context.Context, key string, expectedVersion int, contentJSON, summary, updatedBy string, turnID *int64, req IngressRequest) (*store.Slot, store.SlotDiff, *IngressResult, error) {
	ev, forwardMasterTopic, err := h.prepareIngress(ctx, req)
	if err != nil {
		return nil, store.SlotDiff{}, nil, err
	}
	h.slotMu.Lock()
	sl, diff, inserted, err := h.store.UpsertSlotCASWithEvent(ctx, key, expectedVersion, contentJSON, summary, updatedBy, turnID, ev)
	if err != nil {
		h.slotMu.Unlock()
		return sl, diff, nil, fmt.Errorf("persist slot and event: %w", err)
	}
	snapBytes, _ := json.Marshal(sl)
	_ = h.PublishRetained("sys/slot/"+sl.Key, snapBytes)
	h.slotMu.Unlock()
	h.finishIngress(*inserted, req, forwardMasterTopic, false)
	return sl, diff, &IngressResult{Event: *inserted}, nil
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
	for _, s := range h.subs {
		if s.filter == "" || s.filter == "#" || config.TopicMatch(s.filter, ev.Topic) {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
	h.mu.RUnlock()

	for _, cb := range cbs {
		cb(ev)
	}
}
