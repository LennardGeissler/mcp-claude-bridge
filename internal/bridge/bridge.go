// Package bridge wires the stdio transport to a pluggable remote
// transport. It is deliberately oblivious to the concrete wire
// protocol: a transport.Transport is injected from main, and the
// bridge drives it the same way regardless of whether the remote
// speaks SSE+POST or Streamable HTTP.
//
// A single Bridge value runs three cooperating workers:
//
//  1. stdinPump — reads framed MCP messages from stdin and enqueues
//     them onto the outgoing channel.
//  2. sender    — pops outgoing messages and calls Session.Send on the
//     current session; blocks while no session is open.
//  3. receiver  — opens a Session via the Transport, publishes it,
//     streams Session.Next() messages to stdout, and reconnects on
//     transport error when --reconnect is set.
//
// The stdin reader cannot be interrupted via context on real os.Stdin,
// so on shutdown it is intentionally left running; the caller is
// expected to exit the process shortly after Run returns.
package bridge

import (
	"context"
	"errors"
	"io"
	"log"
	"sync"
	"time"

	"mcp-claude-bridge/internal/config"
	"mcp-claude-bridge/internal/stdio"
	"mcp-claude-bridge/internal/transport"
)

// Bridge ties the stdio transport to the injected remote Transport.
// Create one with New and drive it with Run. A Bridge value is
// single-use.
type Bridge struct {
	cfg       *config.Config
	log       *log.Logger
	transport transport.Transport

	sess *sessionState
}

// New constructs a Bridge. A nil logger is replaced with a discard
// logger. The transport argument must not be nil; main is responsible
// for selecting the right implementation based on cfg.Transport.
func New(cfg *config.Config, logger *log.Logger, tr transport.Transport) *Bridge {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	return &Bridge{
		cfg:       cfg,
		log:       logger,
		transport: tr,
		sess:      newSessionState(),
	}
}

// Run blocks until the bridge terminates. It returns nil on clean
// shutdown (stdin EOF, context canceled) and a non-nil error on
// transport failures that cannot be recovered.
func (b *Bridge) Run(ctx context.Context, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer b.sess.close()

	outgoing := make(chan []byte, 16)

	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	report := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// stdinPump is intentionally NOT added to wg: os.Stdin.Read can't
	// be interrupted on Windows/Unix via context. Leaking the goroutine
	// is acceptable because Run's caller exits the process shortly after.
	go func() {
		report(b.pumpStdin(ctx, in, outgoing))
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		report(b.pumpSender(ctx, outgoing))
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		report(b.pumpReceive(ctx, out))
	}()

	var runErr error
	select {
	case runErr = <-errCh:
	case <-ctx.Done():
		runErr = ctx.Err()
	}
	cancel()
	b.sess.close()
	wg.Wait()

	if runErr == nil || errors.Is(runErr, io.EOF) || errors.Is(runErr, context.Canceled) {
		return nil
	}
	return runErr
}

func (b *Bridge) pumpStdin(ctx context.Context, in io.Reader, outgoing chan<- []byte) error {
	reader := stdio.NewReader(in)
	for {
		msg, err := reader.ReadMessage()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				b.log.Printf("stdin read: %v", err)
			}
			return err
		}
		b.debugf("stdin -> remote: %s", msg)
		select {
		case outgoing <- msg:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (b *Bridge) pumpSender(ctx context.Context, outgoing <-chan []byte) error {
	for {
		var msg []byte
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg = <-outgoing:
		}

		sess, err := b.sess.get(ctx)
		if err != nil {
			return err
		}
		if err := sess.Send(ctx, msg); err != nil {
			if !b.cfg.Reconnect {
				return err
			}
			// Under --reconnect we log and drop: the remote will have
			// reset session state anyway, so retrying the old bytes
			// isn't meaningful.
			b.log.Printf("send failed (will drop and continue): %v", err)
		}
	}
}

func (b *Bridge) pumpReceive(ctx context.Context, out io.Writer) error {
	backoff := b.cfg.ReconnectBackoff
	const maxBackoff = 30 * time.Second

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		sess, err := b.transport.Open(ctx)
		if err != nil {
			if !b.cfg.Reconnect || ctx.Err() != nil {
				return err
			}
			b.log.Printf("transport open failed, retrying in %s: %v", backoff, err)
			if waitErr := sleep(ctx, backoff); waitErr != nil {
				return waitErr
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}

		b.sess.set(sess)
		backoff = b.cfg.ReconnectBackoff // reset after a successful open

		err = b.streamMessages(ctx, sess, out)
		_ = sess.Close()
		b.sess.clear()

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !b.cfg.Reconnect {
			return err
		}
		b.log.Printf("session ended, reconnecting in %s: %v", backoff, err)
		if waitErr := sleep(ctx, backoff); waitErr != nil {
			return waitErr
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
}

func (b *Bridge) streamMessages(ctx context.Context, sess transport.Session, out io.Writer) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		msg, err := sess.Next(ctx)
		if err != nil {
			return err
		}
		b.debugf("remote -> stdout: %s", msg)
		if err := stdio.WriteMessage(out, msg); err != nil {
			return err
		}
	}
}

func (b *Bridge) debugf(format string, args ...any) {
	if b.cfg.Debug {
		b.log.Printf(format, args...)
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		return max
	}
	if next <= 0 {
		return max
	}
	return next
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sessionState holds the currently-active transport.Session and blocks
// readers while no session is published.
//
// Internals: `ready` is a chan that is closed when a session is
// available. After clear() it is replaced with a fresh open channel so
// subsequent get() calls block again. All mutations happen under mu;
// readyClosed tracks the lifecycle of the current ready channel so we
// never close an already-closed channel.
type sessionState struct {
	mu          sync.Mutex
	current     transport.Session
	ready       chan struct{}
	readyClosed bool
	closed      bool
}

func newSessionState() *sessionState {
	return &sessionState{ready: make(chan struct{})}
}

func (s *sessionState) set(sess transport.Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.current = sess
	if !s.readyClosed {
		close(s.ready)
		s.readyClosed = true
	}
}

func (s *sessionState) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.current = nil
	if s.readyClosed {
		s.ready = make(chan struct{})
		s.readyClosed = false
	}
}

func (s *sessionState) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if !s.readyClosed {
		close(s.ready)
		s.readyClosed = true
	}
}

// get blocks until a session is available or ctx is canceled. If the
// state is closed, it returns io.ErrClosedPipe.
func (s *sessionState) get(ctx context.Context) (transport.Session, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, io.ErrClosedPipe
		}
		if s.current != nil {
			sess := s.current
			s.mu.Unlock()
			return sess, nil
		}
		ready := s.ready
		s.mu.Unlock()

		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
