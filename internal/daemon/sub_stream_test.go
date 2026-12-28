package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/store"
)

func startSubTestDaemon(t *testing.T) (*daemon.Client, context.Context, context.CancelFunc) {
	t.Helper()
	mockBin := buildMockACP(t)
	ws, cfgPath := writeTestWorkspace(t, mockBin)
	rtDir, err := os.MkdirTemp("/tmp", "aed-sub-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = d.Run(ctx) }()

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !daemon.IsRunning(paths) {
		t.Fatal("daemon did not become ready")
	}

	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() {
		_ = cl.Down(context.Background())
		_ = cl.Close()
	})
	return cl, ctx, cancel
}

func recvSubEvent(t *testing.T, ch <-chan store.Event, timeout time.Duration) store.Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("sub channel closed unexpectedly")
		}
		return ev
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for sub event")
	}
	return store.Event{}
}

func TestSubDefaultLiveOnlyAndFiltered(t *testing.T) {
	cl, ctx, _ := startSubTestDaemon(t)

	if _, _, err := cl.Pub(ctx, "bus/live/old", `{"n":0}`); err != nil {
		t.Fatal(err)
	}

	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	stream, err := cl.SubFrom(subCtx, "bus/live/#", nil)
	if err != nil {
		t.Fatalf("SubFrom: %v", err)
	}

	select {
	case ev := <-stream.Events:
		t.Fatalf("default live-only sub unexpectedly replayed history: %+v", ev)
	case <-time.After(150 * time.Millisecond):
	}

	if _, _, err := cl.Pub(ctx, "bus/other/skip", `{"n":1}`); err != nil {
		t.Fatal(err)
	}
	seq, _, err := cl.Pub(ctx, "bus/live/new", `{"n":2}`)
	if err != nil {
		t.Fatal(err)
	}
	ev := recvSubEvent(t, stream.Events, 2*time.Second)
	if ev.Seq != seq || ev.Topic != "bus/live/new" {
		t.Fatalf("got event %+v, want seq=%d topic=bus/live/new", ev, seq)
	}

	seq2, _, err := cl.Pub(ctx, "bus/live/new2", `{"n":3}`)
	if err != nil {
		t.Fatal(err)
	}
	ev = recvSubEvent(t, stream.Events, 2*time.Second)
	if ev.Seq != seq2 || ev.Topic != "bus/live/new2" {
		t.Fatalf("got filtered event %+v, want seq=%d topic=bus/live/new2", ev, seq2)
	}
}

func TestSubBacklogLargerThanChannelAndPageOrderedNoDuplicates(t *testing.T) {
	cl, ctx, _ := startSubTestDaemon(t)

	const historical = 260
	const liveBurst = 80
	var wantSeqs []int64
	for i := 0; i < historical; i++ {
		if i%4 == 0 {
			if _, _, err := cl.Pub(ctx, fmt.Sprintf("noise/%03d", i), `{"noise":true}`); err != nil {
				t.Fatal(err)
			}
			continue
		}
		seq, _, err := cl.Pub(ctx, fmt.Sprintf("bus/backlog/%03d", i), fmt.Sprintf(`{"n":%d}`, i))
		if err != nil {
			t.Fatal(err)
		}
		wantSeqs = append(wantSeqs, seq)
	}

	since := int64(0)
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	stream, err := cl.SubFrom(subCtx, "bus/backlog/#", &since)
	if err != nil {
		t.Fatalf("SubFrom: %v", err)
	}

	// Intentionally do not consume historical events yet: ingress must stay
	// responsive while the subscriber is slow.
	pubDone := make(chan struct{})
	go func() {
		defer close(pubDone)
		for i := 0; i < liveBurst; i++ {
			seq, _, err := cl.Pub(ctx, fmt.Sprintf("bus/backlog/live-%03d", i), `{"live":true}`)
			if err != nil {
				t.Errorf("Pub live: %v", err)
				return
			}
			wantSeqs = append(wantSeqs, seq)
		}
	}()
	select {
	case <-pubDone:
	case <-time.After(5 * time.Second):
		t.Fatal("ingress blocked while sub client was slow")
	}

	for i, wantSeq := range wantSeqs {
		ev := recvSubEvent(t, stream.Events, 5*time.Second)
		if ev.Seq != wantSeq {
			t.Fatalf("event %d: got seq=%d topic=%s, want seq=%d", i, ev.Seq, ev.Topic, wantSeq)
		}
		if !strings.HasPrefix(ev.Topic, "bus/backlog/") {
			t.Fatalf("event %d: unexpected topic %q", i, ev.Topic)
		}
		if i > 0 && ev.Seq <= wantSeqs[i-1] {
			t.Fatalf("non-increasing seq at %d: %d after %d", i, ev.Seq, wantSeqs[i-1])
		}
	}
	select {
	case ev := <-stream.Events:
		t.Fatalf("unexpected duplicate/extra event: %+v", ev)
	case <-time.After(150 * time.Millisecond):
	}

	subCancel()
	select {
	case end := <-stream.Done:
		if end.Cursor != wantSeqs[len(wantSeqs)-1] {
			t.Fatalf("end cursor=%d, want %d", end.Cursor, wantSeqs[len(wantSeqs)-1])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sub stream did not finish after cancel")
	}
}

func TestSubStreamReportsCursorOnEOFAndError(t *testing.T) {
	startFake := func(t *testing.T, handler func(conn net.Conn)) string {
		t.Helper()
		sock := filepath.Join(t.TempDir(), "fake.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					handler(conn)
				}(conn)
			}
		}()
		return sock
	}

	writeAck := func(sc *bufio.Scanner, conn net.Conn) {
		_ = sc.Scan()
		_, _ = conn.Write([]byte(`{"ok":true,"result":{"subscribed":"#","cursor":0}}` + "\n"))
	}

	t.Run("EOF", func(t *testing.T) {
		sock := startFake(t, func(conn net.Conn) {
			sc := bufio.NewScanner(conn)
			writeAck(sc, conn)
			_, _ = conn.Write([]byte(`{"seq":5,"topic":"bus/eof","sender":"human:cli","payload_json":"{}"}` + "\n"))
		})
		cl, err := daemon.Dial(sock)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := cl.SubFrom(ctx, "#", nil)
		if err != nil {
			t.Fatal(err)
		}
		ev := recvSubEvent(t, stream.Events, 2*time.Second)
		if ev.Seq != 5 {
			t.Fatalf("seq=%d want 5", ev.Seq)
		}
		end := <-stream.Done
		if end.Cursor != 5 {
			t.Fatalf("EOF cursor=%d, want 5", end.Cursor)
		}
		if end.Err == nil {
			t.Fatal("EOF end.Err is nil, want non-nil")
		}
	})

	t.Run("ErrorFrame", func(t *testing.T) {
		sock := startFake(t, func(conn net.Conn) {
			sc := bufio.NewScanner(conn)
			writeAck(sc, conn)
			_, _ = conn.Write([]byte(`{"seq":7,"topic":"bus/err","sender":"human:cli","payload_json":"{}"}` + "\n"))
			_, _ = conn.Write([]byte(`{"type":"error","error":"db failed","cursor":7}` + "\n"))
		})
		cl, err := daemon.Dial(sock)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := cl.SubFrom(ctx, "#", nil)
		if err != nil {
			t.Fatal(err)
		}
		ev := recvSubEvent(t, stream.Events, 2*time.Second)
		if ev.Seq != 7 {
			t.Fatalf("seq=%d want 7", ev.Seq)
		}
		end := <-stream.Done
		if end.Cursor != 7 {
			t.Fatalf("error cursor=%d, want 7", end.Cursor)
		}
		if end.Err == nil || !strings.Contains(end.Err.Error(), "db failed") || errorsIsEOF(end.Err) {
			t.Fatalf("error end.Err=%v, want db failed", end.Err)
		}
	})
}

func errorsIsEOF(err error) bool {
	return err == io.EOF || strings.Contains(err.Error(), "EOF") || strings.Contains(err.Error(), "connection closed")
}

// Guard that fake event JSON used above decodes as store.Event and that error
// frames are distinguished by their explicit type field.
func TestSubFramesDistinguishable(t *testing.T) {
	var ev store.Event
	if err := json.Unmarshal([]byte(`{"seq":1,"topic":"bus/x","sender":"s","payload_json":"{}"}`), &ev); err != nil || ev.Seq != 1 {
		t.Fatalf("event decode failed: %+v %v", ev, err)
	}
	var frame map[string]any
	if err := json.Unmarshal([]byte(`{"type":"error","error":"boom","cursor":1}`), &frame); err != nil || frame["type"] != "error" {
		t.Fatalf("frame decode failed: %+v %v", frame, err)
	}
}
