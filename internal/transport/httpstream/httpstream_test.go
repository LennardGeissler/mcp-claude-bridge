package httpstream

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"mcp-claude-bridge/internal/config"
)

// mockStreamServer implements enough of the MCP Streamable HTTP
// contract to exercise the client: POST with inline JSON response,
// POST with SSE stream response, POST with 202 ack, GET stream for
// server-initiated messages, and session-id round-tripping.
type mockStreamServer struct {
	srv *httptest.Server

	mu       sync.Mutex
	received [][]byte
	// postMode controls what the handler does with the next incoming POST:
	//   "json"   — reply 200 application/json with the next queued body
	//   "stream" — reply 200 text/event-stream and push all queued bodies
	//              as message events
	//   "accept" — reply 202 Accepted with no body
	postMode   string
	postBodies []string

	// getStreamEnabled controls whether GET returns a stream or 405.
	getStreamEnabled bool

	// getPushCh is forwarded into any active GET SSE stream.
	getPushCh chan string

	// sessionID is set on the first POST response and expected on
	// subsequent requests.
	sessionID string

	// sessionIDSeen records the Mcp-Session-Id header from each
	// incoming request (empty string if absent).
	sessionIDSeen []string
}

func newMockStreamServer(t *testing.T) *mockStreamServer {
	t.Helper()
	m := &mockStreamServer{
		postMode:         "accept",
		getStreamEnabled: true,
		getPushCh:        make(chan string, 16),
		sessionID:        "sess-abc",
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.sessionIDSeen = append(m.sessionIDSeen, r.Header.Get("Mcp-Session-Id"))
		m.mu.Unlock()

		switch r.Method {
		case http.MethodPost:
			m.handlePost(w, r)
		case http.MethodGet:
			m.handleGet(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	m.srv = httptest.NewServer(mux)
	t.Cleanup(func() { m.srv.Close() })
	return m
}

func (m *mockStreamServer) handlePost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.received = append(m.received, append([]byte(nil), body...))
	mode := m.postMode
	bodies := append([]string(nil), m.postBodies...)
	m.postBodies = nil
	m.mu.Unlock()

	w.Header().Set("Mcp-Session-Id", m.sessionID)

	switch mode {
	case "json":
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if len(bodies) > 0 {
			_, _ = io.WriteString(w, bodies[0])
		} else {
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"ok"}`)
		}
	case "stream":
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for _, b := range bodies {
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		}
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

func (m *mockStreamServer) handleGet(w http.ResponseWriter, r *http.Request) {
	if !m.getStreamEnabled {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// Real servers put Mcp-Session-Id on the initialize POST response,
	// not on the standalone GET stream; mirror that here.
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for {
		select {
		case <-r.Context().Done():
			return
		case data := <-m.getPushCh:
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (m *mockStreamServer) setPostMode(mode string, bodies ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.postMode = mode
	m.postBodies = append([]string(nil), bodies...)
}

func (m *mockStreamServer) snapshotReceived() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.received))
	for i, b := range m.received {
		out[i] = append([]byte(nil), b...)
	}
	return out
}

func (m *mockStreamServer) sessionIDsSeen() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.sessionIDSeen...)
}

func newTestTransport(url string) *Transport {
	cfg := &config.Config{
		URL:              url,
		Transport:        "stream",
		Headers:          http.Header{},
		PostTimeout:      2 * time.Second,
		SSEHeaderTimeout: 2 * time.Second,
	}
	return New(cfg, log.New(io.Discard, "", 0))
}

// TestSendReceivesInlineJSONResponse: POST returns 200 application/json
// with the JSON body. That body must surface via Next.
func TestSendReceivesInlineJSONResponse(t *testing.T) {
	mock := newMockStreamServer(t)
	mock.setPostMode("json", `{"jsonrpc":"2.0","id":1,"result":"pong"}`)

	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	if err := sess.Send(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}

	msg, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if !strings.Contains(string(msg), `"pong"`) {
		t.Errorf("Next returned %q, expected pong payload", msg)
	}
}

// TestSendReceivesSSEStreamResponse: POST returns 200 text/event-stream
// with two message events. Both must arrive via Next in order.
func TestSendReceivesSSEStreamResponse(t *testing.T) {
	mock := newMockStreamServer(t)
	mock.setPostMode("stream",
		`{"jsonrpc":"2.0","method":"notif/progress","params":{"p":0.5}}`,
		`{"jsonrpc":"2.0","id":1,"result":"pong"}`,
	)

	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	if err := sess.Send(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}

	first, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("Next 1: %v", err)
	}
	second, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("Next 2: %v", err)
	}
	if !strings.Contains(string(first), `"notif/progress"`) {
		t.Errorf("first Next = %q", first)
	}
	if !strings.Contains(string(second), `"pong"`) {
		t.Errorf("second Next = %q", second)
	}
}

// TestSessionIDIsEchoed: the server sets Mcp-Session-Id on the first
// POST response; subsequent POSTs must include it.
func TestSessionIDIsEchoed(t *testing.T) {
	mock := newMockStreamServer(t)
	// First POST replies 202 and sets the session id header.
	// Second POST we expect to carry that id.
	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	for i := 0; i < 2; i++ {
		if err := sess.Send(ctx, []byte(`{"jsonrpc":"2.0","method":"notif"}`)); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}

	seen := mock.sessionIDsSeen()
	// Sequence is: GET (initial stream), POST #1, POST #2. The GET
	// request has no session id yet; POST #1 also has none (server
	// hasn't told us yet); POST #2 must carry "sess-abc".
	var postIDs []string
	for i, s := range seen {
		if i == 0 {
			continue // GET
		}
		postIDs = append(postIDs, s)
	}
	if len(postIDs) != 2 {
		t.Fatalf("expected 2 POSTs, saw %d (all reqs: %v)", len(postIDs), seen)
	}
	if postIDs[1] != "sess-abc" {
		t.Errorf("second POST Mcp-Session-Id = %q, want %q (all reqs: %v)", postIDs[1], "sess-abc", seen)
	}
}

// TestGetStreamDelivers: a server-initiated message pushed through the
// GET stream must surface via Next.
func TestGetStreamDelivers(t *testing.T) {
	mock := newMockStreamServer(t)
	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	mock.getPushCh <- `{"jsonrpc":"2.0","method":"notif/pushed"}`

	msg, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if !strings.Contains(string(msg), `"notif/pushed"`) {
		t.Errorf("Next = %q", msg)
	}
}

// TestNoGetStreamFallback: server returns 405 to GET. Open must still
// succeed and Send must still work.
func TestNoGetStreamFallback(t *testing.T) {
	mock := newMockStreamServer(t)
	mock.getStreamEnabled = false
	mock.setPostMode("json", `{"jsonrpc":"2.0","id":1,"result":"ok"}`)

	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open with no-GET server: %v", err)
	}
	defer sess.Close()

	if err := sess.Send(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}
	msg, err := sess.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if !strings.Contains(string(msg), `"ok"`) {
		t.Errorf("Next = %q", msg)
	}
}

// TestCloseUnblocksNext: after Close, Next must return rather than
// block forever.
func TestCloseUnblocksNext(t *testing.T) {
	mock := newMockStreamServer(t)
	tr := newTestTransport(mock.srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := sess.Next(context.Background())
		done <- err
	}()

	// Give Next a moment to start blocking.
	time.Sleep(50 * time.Millisecond)
	_ = sess.Close()

	select {
	case <-done:
		// ok
	case <-time.After(2 * time.Second):
		t.Fatal("Next did not return after Close")
	}
}

// TestSendFailsOnHTTPError: a 500 response from POST must surface as
// an error from Send.
func TestSendFailsOnHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			// Return 405 so Open succeeds without a stream.
			http.Error(w, "no stream", http.StatusMethodNotAllowed)
			return
		}
		http.Error(w, "kaboom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	tr := newTestTransport(srv.URL + "/mcp")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sess, err := tr.Open(ctx)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	err = sess.Send(ctx, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error from Send on 500, got nil")
	}
}
