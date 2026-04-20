// Package transport defines the wire protocol abstraction that the
// bridge drives. A Transport opens Sessions; a Session multiplexes
// outgoing and incoming MCP messages over whichever concrete protocol
// the transport implements (classic SSE+POST, Streamable HTTP, ...).
//
// Bridge is deliberately oblivious to the concrete transport: it
// opens a Session, streams bytes in both directions, and reconnects
// through the same Transport on failure.
package transport

import "context"

// Session is an active connection to a remote MCP server. Sessions
// are single-use: once any method returns a non-recoverable error,
// the caller should Close and request a fresh session via
// Transport.Open.
type Session interface {
	// Send delivers a single JSON-RPC message to the remote. It
	// blocks until the server acknowledges the message or ctx is
	// done.
	Send(ctx context.Context, msg []byte) error

	// Next returns the next inbound JSON-RPC payload, already stripped
	// of any transport-level framing. It blocks until a message is
	// available, the session ends, or ctx is done.
	Next(ctx context.Context) ([]byte, error)

	// Close tears down the session. Further calls to Send or Next
	// return an error. Close is safe to call multiple times.
	Close() error
}

// Transport opens Sessions against a configured remote. A single
// Transport is expected to be reused across reconnects.
type Transport interface {
	// Open establishes a new Session, blocking until it is ready for
	// Send and Next, or returns an error.
	Open(ctx context.Context) (Session, error)
}
