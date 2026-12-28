package acpserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/acpserver"
	"github.com/aed-runtime/aed/internal/daemon"
)

func TestACPStdinEOFDoesNotWaitForQueuedPromptRPC(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "fake-run.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	promptSeen := make(chan struct{})
	promptClosed := make(chan struct{})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				sc := bufio.NewScanner(conn)
				if !sc.Scan() {
					return
				}
				var req struct {
					Method string `json:"method"`
				}
				if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
					return
				}
				switch req.Method {
				case "acp.permissions":
					_, _ = conn.Write([]byte(`{"ok":true,"result":{"watching":true}}` + "\n"))
					for sc.Scan() {
					}
				case "acp.history":
					_, _ = conn.Write([]byte(`{"ok":true,"result":[]}` + "\n"))
				case "acp.prompt":
					close(promptSeen)
					for sc.Scan() {
					}
					close(promptClosed)
				}
			}(conn)
		}
	}()

	cl, err := daemon.Dial(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := acpserver.New(cl, inR, outW)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ctx)
		_ = outW.Close()
		done <- err
	}()
	// Drain stdout like a live ACP peer.
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
		}
	}()

	req, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": "aed-master",
			"prompt":    []map[string]any{{"type": "text", "text": "queued prompt"}},
		},
	})
	if _, err := inW.Write(append(req, '\n')); err != nil {
		t.Fatal(err)
	}
	select {
	case <-promptSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("prompt RPC was not issued")
	}

	// Frontend stdin EOF must cancel the in-flight queued prompt RPC and return.
	if err := inW.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after stdin EOF with queued prompt RPC")
	}
	select {
	case <-promptClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("queued prompt RPC connection did not close after stdin EOF")
	}
}
