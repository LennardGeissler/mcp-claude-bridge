// Package ssehttp implements the classic MCP transport: a long-lived
// SSE GET stream paired with a POST endpoint discovered during the
// handshake. This is the transport most MCP servers ship today.
package ssehttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"mcp-claude-bridge/internal/config"
	"mcp-claude-bridge/internal/sse"
	"mcp-claude-bridge/internal/stdio"
	"mcp-claude-bridge/internal/transport"
)

// Transport implements transport.Transport for the SSE+POST wire
// protocol. Each call to Open performs a fresh handshake; sessions
// are independent and share only the underlying HTTP clients.
type Transport struct {
	cfg        *config.Config
	log        *log.Logger
	sseClient  *http.Client
	postClient *http.Client
}

// New constructs an SSE Transport from a parsed Config. A nil logger
// is replaced with a discard logger.
func New(cfg *config.Config, logger *log.Logger) *Transport {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	tlsCfg := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}

	sseHTTP := http.DefaultTransport.(*http.Transport).Clone()
	sseHTTP.ResponseHeaderTimeout = cfg.SSEHeaderTimeout
	sseHTTP.TLSClientConfig = tlsCfg

	postHTTP := http.DefaultTransport.(*http.Transport).Clone()
	postHTTP.TLSClientConfig = tlsCfg

	return &Transport{
		cfg: cfg,
		log: logger,
		// NOTE: no Client.Timeout on sseClient — SSE is long-lived.
		// Per-POST timeouts are enforced inside Send via context.
		sseClient:  &http.Client{Transport: sseHTTP},
		postClient: &http.Client{Transport: postHTTP},
	}
}

// Open performs the SSE handshake and returns a ready Session.
func (t *Transport) Open(ctx context.Context) (transport.Session, error) {
	conn, err := sse.Connect(ctx, t.sseClient, t.cfg.URL, t.cfg.Headers)
	if err != nil {
		return nil, err
	}
	t.log.Printf("sse connected, message endpoint: %s", conn.MessageEndpoint)
	return &session{
		cfg:        t.cfg,
		log:        t.log,
		postClient: t.postClient,
		conn:       conn,
	}, nil
}

type session struct {
	cfg        *config.Config
	log        *log.Logger
	postClient *http.Client
	conn       *sse.Connection
}

func (s *session) Send(ctx context.Context, msg []byte) error {
	reqCtx := ctx
	var cancel context.CancelFunc
	if s.cfg.PostTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, s.cfg.PostTimeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, s.conn.MessageEndpoint, bytes.NewReader(msg))
	if err != nil {
		return err
	}
	req.Header = s.cfg.Headers.Clone()
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.postClient.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", s.conn.MessageEndpoint, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		return fmt.Errorf("POST %s: %s: %s", s.conn.MessageEndpoint, resp.Status, strings.TrimSpace(string(errBody)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return nil
}

func (s *session) Next(ctx context.Context) ([]byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ev, err := s.conn.Parser.Next()
		if err != nil {
			return nil, err
		}
		if s.cfg.Debug {
			s.log.Printf("remote -> stdout: event=%q data=%q", ev.Type, ev.Data)
		}
		if ev.Type != "" && !strings.EqualFold(ev.Type, "message") {
			continue
		}
		data := strings.TrimSpace(ev.Data)
		if data == "" || !stdio.LooksLikeJSON(data) {
			continue
		}
		return []byte(data), nil
	}
}

func (s *session) Close() error {
	if s.conn == nil {
		return nil
	}
	return s.conn.Close()
}
