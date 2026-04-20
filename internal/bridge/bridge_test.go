package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"mcp-claude-bridge/internal/config"
	"mcp-claude-bridge/internal/transport/ssehttp"
)

// mockServer implements the MCP SSE transport contract: a GET endpoint
// that emits `endpoint` then streams `message` events, plus a POST
// endpoint that records inbound messages.
type mockServer struct {
	srv *httptest.Server

	mu       sync.Mutex
	received [][]byte

	// pushCh is written into by tests; events are forwarded to all
	// active SSE connections.
	pushCh chan string

	// connOpen is closed the first time a client connects the SSE GET.
	connOpenOnce sync.Once
	connOpen     chan struct{}
}

func newMockServer(t *testing.T) *mockServer {
	t.Helper()
	m := &mockServer{
		pushCh:   make(chan string, 16),
		connOpen: make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		fmt.Fprintf(w, "event: endpoint\ndata: /messages?sessionId=test\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		m.connOpenOnce.Do(func() { close(m.connOpen) })

		for {
			select {
			case <-r.Context().Done():
				return
			case data := <-m.pushCh:
				fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	})
	mux.HandleFunc("/messages", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		m.received = append(m.received, append([]byte(nil), body...))
		m.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	})
	m.srv = httptest.NewServer(mux)
	t.Cleanup(func() { m.srv.Close() })
	return m
}

func (m *mockServer) push(data string) { m.pushCh <- data }

func (m *mockServer) snapshotReceived() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.received))
	for i, b := range m.received {
		out[i] = append([]byte(nil), b...)
	}
	return out
}

func TestBridgeRoundTrip(t *testing.T) {
	mock := newMockServer(t)

	cfg := &config.Config{
		URL:              mock.srv.URL + "/mcp",
		Headers:          http.Header{},
		PostTimeout:      2 * time.Second,
		SSEHeaderTimeout: 2 * time.Second,
		ReconnectBackoff: 100 * time.Millisecond,
		Transport:        "sse",
	}
	logger := log.New(os.Stderr, "[test] ", 0)
	b := New(cfg, logger, ssehttp.New(cfg, logger))

	inR, inW := io.Pipe()
	var out safeBuffer

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx, inR, &out) }()

	// Wait for the SSE connection to open so the sender has an endpoint.
	select {
	case <-mock.connOpen:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for SSE connect")
	}

	// Client -> server: write a plain JSON line to stdin.
	outgoing := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
	if _, err := io.WriteString(inW, outgoing+"\n"); err != nil {
		t.Fatalf("write stdin: %v", err)
	}

	if err := waitFor(3*time.Second, func() bool {
		return len(mock.snapshotReceived()) >= 1
	}); err != nil {
		t.Fatalf("timeout waiting for POST: %v", err)
	}
	got := mock.snapshotReceived()[0]
	if string(got) != outgoing {
		t.Errorf("POST body = %q, want %q", got, outgoing)
	}

	// Server -> client: push an SSE message and verify it reaches stdout.
	incoming := `{"jsonrpc":"2.0","id":1,"result":"pong"}`
	mock.push(incoming)

	if err := waitFor(3*time.Second, func() bool {
		return strings.Contains(out.String(), `"pong"`)
	}); err != nil {
		t.Fatalf("timeout waiting for stdout payload: got %q", out.String())
	}
	if !json.Valid(bytes.TrimSpace([]byte(out.String()))) {
		t.Errorf("stdout not valid JSON: %q", out.String())
	}

	// Clean shutdown: close stdin -> stdinPump returns EOF -> Run returns.
	_ = inW.Close()
	select {
	case err := <-runDone:
		if err != nil {
			t.Errorf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("Run did not return after stdin EOF")
	}
}

func TestBridgeContextCancel(t *testing.T) {
	mock := newMockServer(t)

	cfg := &config.Config{
		URL:              mock.srv.URL + "/mcp",
		Headers:          http.Header{},
		PostTimeout:      2 * time.Second,
		SSEHeaderTimeout: 2 * time.Second,
		ReconnectBackoff: 50 * time.Millisecond,
		Transport:        "sse",
	}
	logger := log.New(io.Discard, "", 0)
	b := New(cfg, logger, ssehttp.New(cfg, logger))

	inR, inW := io.Pipe()
	defer inW.Close()
	var out safeBuffer

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx, inR, &out) }()

	select {
	case <-mock.connOpen:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for SSE connect")
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Errorf("Run on ctx cancel returned: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

func waitFor(d time.Duration, cond func() bool) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("condition not met within %s", d)
}

// safeBuffer is a bytes.Buffer guarded by a mutex so the test can read
// it while the bridge writes to it.
type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
