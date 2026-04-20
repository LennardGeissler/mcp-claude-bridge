// Package httpstream implements the MCP Streamable HTTP transport: a
// single endpoint URL that accepts POSTs for client→server messages
// and either replies with a single JSON body, an SSE stream that
// carries the response plus any number of server-initiated messages,
// or a 202 acknowledgment. An optional GET on the same URL opens a
// long-lived SSE stream for server-push outside of any request.
//
// Session identity is tracked via the Mcp-Session-Id header: whatever
// the server returns on the first POST response (typically the
// initialize response) is echoed on every subsequent request.
package httpstream

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"

	"mcp-claude-bridge/internal/config"
	"mcp-claude-bridge/internal/sse"
	"mcp-claude-bridge/internal/stdio"
	"mcp-claude-bridge/internal/transport"
)

const sessionIDHeader = "Mcp-Session-Id"

// Transport implements transport.Transport for the Streamable HTTP
// wire protocol.
type Transport struct {
	cfg    *config.Config
	log    *log.Logger
	client *http.Client
}

// New constructs a Streamable HTTP Transport from a parsed Config. A
// nil logger is replaced with a discard logger.
func New(cfg *config.Config, logger *log.Logger) *Transport {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	tlsCfg := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}

	httpTr := http.DefaultTransport.(*http.Transport).Clone()
	httpTr.TLSClientConfig = tlsCfg
	// SSEHeaderTimeout applies to the response-header read on the
	// standalone GET stream (which is long-lived like SSE). POST
	// timeouts are enforced per-call via context.
	httpTr.ResponseHeaderTimeout = cfg.SSEHeaderTimeout

	return &Transport{
		cfg: cfg,
		log: logger,
		// NOTE: no Client.Timeout — streams are long-lived.
		client: &http.Client{Transport: httpTr},
	}
}

// Open starts a new Streamable HTTP session. It attempts to open a
// standalone GET stream for server-initiated messages; if the server
// advertises it doesn't support one (405 Method Not Allowed), the
// session still works for POST-only round-trips.
func (t *Transport) Open(ctx context.Context) (transport.Session, error) {
	sessCtx, cancel := context.WithCancel(ctx)
	s := &session{
		t:        t,
		log:      t.log,
		ctx:      sessCtx,
		cancel:   cancel,
		incoming: make(chan []byte, 16),
	}

	if err := s.startGetStream(); err != nil {
		if !errors.Is(err, errNoServerPush) {
			cancel()
			return nil, err
		}
		t.log.Printf("httpstream: server does not support standalone GET stream; POST-only mode")
	} else {
		t.log.Printf("httpstream: standalone GET stream opened")
	}
	return s, nil
}

// errNoServerPush is returned when the server responds 405 to the
// initial GET, indicating it only supports the POST half of the
// protocol.
var errNoServerPush = errors.New("httpstream: server does not support standalone GET stream")

type session struct {
	t *Transport

	log *log.Logger

	ctx    context.Context
	cancel context.CancelFunc

	wg sync.WaitGroup

	mu        sync.Mutex
	sessionID string
	closed    bool

	incoming chan []byte
}

func (s *session) getSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionID
}

func (s *session) setSessionID(id string) {
	if id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessionID == "" {
		s.sessionID = id
		s.log.Printf("httpstream: session id established (%s)", id)
	}
}

// startGetStream opens a GET against the endpoint and, if the server
// responds with a 200 SSE stream, spawns a goroutine to consume it.
// A 405 response is translated to errNoServerPush so the caller can
// decide whether to proceed.
func (s *session) startGetStream() error {
	req, err := http.NewRequestWithContext(s.ctx, http.MethodGet, s.t.cfg.URL, nil)
	if err != nil {
		return err
	}
	req.Header = s.t.cfg.Headers.Clone()
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "text/event-stream")
	}
	if id := s.getSessionID(); id != "" {
		req.Header.Set(sessionIDHeader, id)
	}
	resp, err := s.t.client.Do(req)
	if err != nil {
		return fmt.Errorf("GET %s: %w", s.t.cfg.URL, err)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		// fall through to stream
	case http.StatusMethodNotAllowed:
		resp.Body.Close()
		return errNoServerPush
	default:
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		return fmt.Errorf("GET %s: %s: %s", s.t.cfg.URL, resp.Status, strings.TrimSpace(string(b)))
	}
	s.setSessionID(resp.Header.Get(sessionIDHeader))
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		resp.Body.Close()
		return fmt.Errorf("GET %s: unexpected content-type %q", s.t.cfg.URL, ct)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer resp.Body.Close()
		s.consumeSSE(resp.Body, "get-stream")
	}()
	return nil
}

// consumeSSE drains an SSE stream into s.incoming. label is used for
// debug logging only. It returns when the stream ends or s.ctx is
// canceled.
func (s *session) consumeSSE(body io.Reader, label string) {
	parser := sse.NewParser(body)
	for {
		ev, err := parser.Next()
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			s.log.Printf("httpstream: %s sse error: %v", label, err)
			return
		}
		if s.t.cfg.Debug {
			s.log.Printf("httpstream %s -> stdout: event=%q data=%q", label, ev.Type, ev.Data)
		}
		if ev.Type != "" && !strings.EqualFold(ev.Type, "message") {
			continue
		}
		data := strings.TrimSpace(ev.Data)
		if data == "" || !stdio.LooksLikeJSON(data) {
			continue
		}
		select {
		case s.incoming <- []byte(data):
		case <-s.ctx.Done():
			return
		}
	}
}

// Send POSTs msg to the endpoint. Depending on the server's response
// content-type, it reads an inline JSON body into s.incoming, spawns
// a goroutine to consume an SSE stream into s.incoming, or returns
// immediately for an empty 202 ack.
func (s *session) Send(ctx context.Context, msg []byte) error {
	reqCtx := ctx
	var cancel context.CancelFunc
	if s.t.cfg.PostTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, s.t.cfg.PostTimeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, s.t.cfg.URL, bytes.NewReader(msg))
	if err != nil {
		return err
	}
	req.Header = s.t.cfg.Headers.Clone()
	req.Header.Set("Content-Type", "application/json")
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json, text/event-stream")
	}
	if id := s.getSessionID(); id != "" {
		req.Header.Set(sessionIDHeader, id)
	}
	resp, err := s.t.client.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", s.t.cfg.URL, err)
	}
	s.setSessionID(resp.Header.Get(sessionIDHeader))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		return fmt.Errorf("POST %s: %s: %s", s.t.cfg.URL, resp.Status, strings.TrimSpace(string(b)))
	}

	ct := resp.Header.Get("Content-Type")
	switch {
	case strings.HasPrefix(ct, "application/json"):
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return fmt.Errorf("POST %s: read body: %w", s.t.cfg.URL, err)
		}
		body = bytes.TrimSpace(body)
		if len(body) == 0 {
			return nil
		}
		if !stdio.LooksLikeJSON(string(body)) {
			s.log.Printf("httpstream: POST response body is not JSON, discarding (%d bytes)", len(body))
			return nil
		}
		select {
		case s.incoming <- body:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
		return nil

	case strings.HasPrefix(ct, "text/event-stream"):
		// Hand the stream off to a background consumer so Send can
		// return as soon as the POST is acknowledged. The goroutine
		// stays alive until the server closes the stream or the
		// session is Closed.
		//
		// We hold mu across wg.Add + go spawn so a concurrent Close
		// cannot race wg.Wait against a fresh wg.Add — which would
		// panic with "WaitGroup is reused before previous Wait has
		// returned".
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			resp.Body.Close()
			return io.ErrClosedPipe
		}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer resp.Body.Close()
			s.consumeSSE(resp.Body, "post-response")
		}()
		return nil

	default:
		// 202 Accepted / empty body for notifications and acks.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		return nil
	}
}

func (s *session) Next(ctx context.Context) ([]byte, error) {
	select {
	case msg, ok := <-s.incoming:
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *session) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.cancel()
	s.wg.Wait()
	return nil
}
