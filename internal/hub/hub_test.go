package hub_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

// minimal real MQTT v5 wire client for testing real socket & TCP connections
type testMQTTClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialMQTT(t *testing.T, network, addr, clientID, user, pass string) (*testMQTTClient, packets.Packet) {
	t.Helper()
	conn, err := net.DialTimeout(network, addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s %s: %v", network, addr, err)
	}
	c := &testMQTTClient{conn: conn, r: bufio.NewReader(conn)}
	pk := packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Connect},
		ProtocolVersion: 5,
		Connect: packets.ConnectParams{
			ProtocolName:     []byte("MQTT"),
			Clean:            true,
			Keepalive:        30,
			ClientIdentifier: clientID,
			Username:         []byte(user),
			UsernameFlag:     user != "",
			Password:         []byte(pass),
			PasswordFlag:     pass != "",
		},
	}
	var buf bytes.Buffer
	if err := pk.ConnectEncode(&buf); err != nil {
		t.Fatalf("ConnectEncode: %v", err)
	}
	if _, err := conn.Write(buf.Bytes()); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	ack := c.readPacket(t)
	return c, ack
}

func (c *testMQTTClient) readPacket(t *testing.T) packets.Packet {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var fh packets.FixedHeader
	b, err := c.r.ReadByte()
	if err != nil {
		t.Fatalf("read fixed header byte: %v", err)
	}
	if err := fh.Decode(b); err != nil {
		t.Fatalf("decode fh: %v", err)
	}
	rem, _, err := packets.DecodeLength(c.r)
	if err != nil {
		t.Fatalf("decode remaining len: %v", err)
	}
	fh.Remaining = rem
	body := make([]byte, rem)
	for n := 0; n < rem; {
		m, err := c.r.Read(body[n:])
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		n += m
	}
	pk := packets.Packet{FixedHeader: fh, ProtocolVersion: 5}
	switch fh.Type {
	case packets.Connack:
		_ = pk.ConnackDecode(body)
	case packets.Suback:
		_ = pk.SubackDecode(body)
	case packets.Publish:
		_ = pk.PublishDecode(body)
	case packets.Puback:
		_ = pk.PubackDecode(body)
	}
	return pk
}

func (c *testMQTTClient) subscribe(t *testing.T, filter string) {
	t.Helper()
	pk := packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Subscribe, Qos: 1},
		ProtocolVersion: 5,
		PacketID:        1,
		Filters:         packets.Subscriptions{{Filter: filter, Qos: 0}},
	}
	var buf bytes.Buffer
	if err := pk.SubscribeEncode(&buf); err != nil {
		t.Fatalf("SubscribeEncode: %v", err)
	}
	if _, err := c.conn.Write(buf.Bytes()); err != nil {
		t.Fatalf("write SUBSCRIBE: %v", err)
	}
	ack := c.readPacket(t)
	if ack.FixedHeader.Type != packets.Suback {
		t.Fatalf("expected SUBACK, got %v", ack.FixedHeader.Type)
	}
}

func (c *testMQTTClient) publish(t *testing.T, topic string, payload []byte) {
	t.Helper()
	pk := packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: 1},
		ProtocolVersion: 5,
		PacketID:        2,
		TopicName:       topic,
		Payload:         payload,
	}
	var buf bytes.Buffer
	if err := pk.PublishEncode(&buf); err != nil {
		t.Fatalf("PublishEncode: %v", err)
	}
	if _, err := c.conn.Write(buf.Bytes()); err != nil {
		t.Fatalf("write PUBLISH: %v", err)
	}
	_ = c.readPacket(t) // PUBACK (or reason code)
}

func (c *testMQTTClient) close() { _ = c.conn.Close() }

func newTestHub(t testing.TB, tcpListen string) (*hub.Hub, *store.Store, config.Paths) {
	t.Helper()
	ws := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:            "test-inst",
			WorkspaceAbs:    ws,
			InitialMaster:   "arch",
			MaxGroundingTTL: 8,
		},
		MQTT: config.MQTTConfig{
			UnixSocket:          true,
			TCPListen:           tcpListen,
			GroundingPrincipals: []string{"ext:*"},
		},
	}
	if _, err := st.ForceSetMaster(context.Background(), "arch"); err != nil {
		t.Fatal(err)
	}

	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatalf("hub.New: %v", err)
	}
	if err := hb.Start(context.Background()); err != nil {
		t.Fatalf("hub.Start: %v", err)
	}
	t.Cleanup(func() { _ = hb.Close() })
	return hb, st, paths
}

func TestHubUnixSocketExternalPublishSinglePersistAndACL(t *testing.T) {
	hb, st, paths := newTestHub(t, "")
	ctx := context.Background()

	subClient, ack := dialMQTT(t, "unix", paths.MQTTSock, "sub1", "ci", "")
	defer subClient.close()
	if ack.ReasonCode != 0 {
		t.Fatalf("unix connect rejected: %d", ack.ReasonCode)
	}
	subClient.subscribe(t, "bus/#")

	pubClient, ack2 := dialMQTT(t, "unix", paths.MQTTSock, "pub1", "verilator", "")
	defer pubClient.close()
	if ack2.ReasonCode != 0 {
		t.Fatalf("unix pub connect rejected: %d", ack2.ReasonCode)
	}

	// External publish to sys/# must be denied by ACL and NOT persisted.
	pubClient.publish(t, "sys/instance/master", []byte(`{"hack":true}`))
	pubClient.publish(t, "human/reply/perm_test", []byte(`{"allow":true}`))
	// External publish to bus/build/done must be persisted ONCE with full TTL=8 and raw JSON preserved.
	raw := []byte(`{"case":"ld_fwd_03","ok":true}`)
	pubClient.publish(t, "bus/build/done", raw)

	got := subClient.readPacket(t)
	if got.TopicName != "bus/build/done" {
		t.Fatalf("received topic = %q, want bus/build/done", got.TopicName)
	}
	if string(got.Payload) != string(raw) {
		t.Fatalf("payload mutated: got %q, want %q", string(got.Payload), string(raw))
	}

	// Verify MQTT v5 user properties attached
	props := map[string]string{}
	for _, up := range got.Properties.User {
		props[up.Key] = up.Val
	}
	if props["aed-sender"] != "ext:verilator" || props["aed-ttl"] != "8" || props["aed-seq"] == "" {
		t.Fatalf("missing expected user properties: %+v", props)
	}

	// Verify SQLite has exactly 1 event (no double write, no sys/ event)
	evs, err := st.ListEventsSince(ctx, "#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Topic != "bus/build/done" || evs[0].GroundingTTL != 8 || evs[0].Sender != "ext:verilator" {
		t.Fatalf("unexpected events in store: %+v", evs)
	}

	// State heartbeat must NOT insert into events table
	if err := hb.PublishStateRetained("arch", []byte(`{"state":"idle"}`)); err != nil {
		t.Fatalf("PublishStateRetained: %v", err)
	}
	evs2, _ := st.ListEventsSince(ctx, "#", 0, 50)
	if len(evs2) != 1 {
		t.Fatalf("state heartbeat polluted events table: got %d", len(evs2))
	}
}

func TestHubTCPTokenAuth(t *testing.T) {
	// Pick an ephemeral free port first
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	hb, _, _ := newTestHub(t, addr)

	// Wrong token rejected
	bad, ack := dialMQTT(t, "tcp", addr, "bad1", "remote", "wrong-token")
	bad.close()
	if ack.ReasonCode == 0 {
		t.Fatalf("expected bad TCP token to be rejected, got ReasonCode 0")
	}

	// Correct token accepted
	good, ack2 := dialMQTT(t, "tcp", addr, "good1", "remote", hb.Token())
	defer good.close()
	if ack2.ReasonCode != 0 {
		t.Fatalf("expected valid TCP token to succeed, got ReasonCode %d", ack2.ReasonCode)
	}
}

func TestHubInboxMasterRoutingAndFencingEpoch(t *testing.T) {
	hb, st, paths := newTestHub(t, "")
	ctx := context.Background()

	// Subscribe to inbox/arch over MQTT to verify forwarding from inbox/master
	sub, _ := dialMQTT(t, "unix", paths.MQTTSock, "watch-arch", "watcher", "")
	defer sub.close()
	sub.subscribe(t, "inbox/arch")

	res, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/master",
		Sender:      "human:cli",
		PayloadJSON: `{"msg":"hello master"}`,
	})
	if err != nil {
		t.Fatalf("Ingress inbox/master failed: %v", err)
	}
	if res.Event.EffectiveTarget != "arch" || res.Event.GroundingTTL != 8 {
		t.Fatalf("unexpected event: %+v", res.Event)
	}

	// Must have forwarded to inbox/arch
	fwd := sub.readPacket(t)
	if fwd.TopicName != "inbox/arch" || string(fwd.Payload) != `{"msg":"hello master"}` {
		t.Fatalf("unexpected forwarded packet: topic=%q payload=%q", fwd.TopicName, string(fwd.Payload))
	}

	// Fencing epoch check: acquire lease (epoch=1), stale epoch=99 must fail with [ESTALE]
	lease, granted, err := st.AcquireLease(ctx, "lock/rtl/lsu", "lsu", "ttl", nil, 60, time.Now().UnixMilli())
	if err != nil || !granted {
		t.Fatalf("AcquireLease: %v %v", granted, err)
	}
	stale := int64(99)
	_, err = hb.Ingress(ctx, hub.IngressRequest{
		Topic:         "bus/rtl/lsu",
		Sender:        "agent:lsu",
		CallerAgentID: "lsu",
		FenceResource: "lock/rtl/lsu",
		FenceEpoch:    &stale,
		PayloadJSON:   `{"ok":false}`,
	})
	if err == nil || !strings.Contains(err.Error(), "[ESTALE]") {
		t.Fatalf("expected [ESTALE] error, got %v", err)
	}

	// Matching epoch succeeds
	validEpoch := lease.Epoch
	rawPayload, _ := json.Marshal(map[string]bool{"ok": true})
	_, err = hb.Ingress(ctx, hub.IngressRequest{
		Topic:         "bus/rtl/lsu",
		Sender:        "agent:lsu",
		CallerAgentID: "lsu",
		FenceResource: "lock/rtl/lsu",
		FenceEpoch:    &validEpoch,
		GroundingTTL:  func() *int { v := 5; return &v }(),
		PayloadJSON:   string(rawPayload),
	})
	if err != nil {
		t.Fatalf("expected valid fence epoch to succeed, got %v", err)
	}
	_ = filepath.Base(paths.MQTTSock)
}

func TestEmptyGroundingListStillAcceptsMQTT(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	ws := t.TempDir()
	path := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(path, []byte(`[instance]
initial_master="a"
[presets.mock]
command="dummy"
[agents.a]
preset="mock"
[mqtt]
grounding_principals=[]
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err = hb.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer hb.Close()
	pub, _ := dialMQTT(t, "unix", paths.MQTTSock, "ci", "ci", "")
	defer pub.close()
	pub.publish(t, "bus/build/done", []byte(`{}`))
	evs, err := st.ListAllEventsSince(t.Context(), 0)
	if err != nil || len(evs) != 1 || evs[0].GroundingTTL != 0 || evs[0].Sender != "ext:ci" {
		t.Fatalf("external: %+v %v", evs, err)
	}
	human, err := hb.Ingress(t.Context(), hub.IngressRequest{Sender: "human:cli", Topic: "bus/build/done"})
	if err != nil || human.Event.GroundingTTL != cfg.Instance.MaxGroundingTTL {
		t.Fatalf("human: %+v %v", human, err)
	}
}
