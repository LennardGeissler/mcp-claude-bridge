// Package config parses CLI flags for the bridge binary. The binary
// name is passed in by the caller so this package stays free of any
// project-specific identity.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Config holds all runtime options for the bridge.
type Config struct {
	URL                string
	Transport          string
	Headers            http.Header
	PostTimeout        time.Duration
	SSEHeaderTimeout   time.Duration
	Reconnect          bool
	ReconnectBackoff   time.Duration
	InsecureSkipVerify bool
	Debug              bool
	ShowVersion        bool
}

// TransportSSE and TransportStream are the allowed values for the
// --transport flag. Kept as constants so main and tests can refer to
// them by name rather than by magic string.
const (
	TransportSSE    = "sse"
	TransportStream = "stream"
)

// headerFlag implements flag.Value so --header can be passed multiple times.
type headerFlag struct {
	headers http.Header
}

func (h *headerFlag) String() string {
	if h == nil || h.headers == nil {
		return ""
	}
	var parts []string
	for k, vs := range h.headers {
		for _, v := range vs {
			parts = append(parts, fmt.Sprintf("%s: %s", k, v))
		}
	}
	return strings.Join(parts, ", ")
}

func (h *headerFlag) Set(raw string) error {
	k, v, ok := strings.Cut(raw, ":")
	if !ok {
		return fmt.Errorf("header %q is not in 'Key: Value' form", raw)
	}
	k = strings.TrimSpace(k)
	v = strings.TrimSpace(v)
	if k == "" {
		return fmt.Errorf("header %q has empty key", raw)
	}
	if h.headers == nil {
		h.headers = http.Header{}
	}
	h.headers.Add(k, v)
	return nil
}

// Parse parses args (without the program name) and returns a Config.
// The binaryName is used only for help text and flag error messages;
// passing it in (instead of hardcoding) keeps this package free of any
// project-specific identity.
//
// Unknown flags or invalid values return an error. When -h/--help is
// requested, Parse returns flag.ErrHelp after writing usage to out.
func Parse(binaryName string, args []string, out io.Writer) (*Config, error) {
	if binaryName == "" {
		binaryName = "bridge"
	}
	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(out)

	cfg := &Config{Headers: http.Header{}}
	hf := &headerFlag{headers: cfg.Headers}

	fs.StringVar(&cfg.URL, "url", "", "Remote MCP endpoint URL (e.g. https://host:5183/mcp)")
	fs.StringVar(&cfg.Transport, "transport", TransportSSE, "Remote transport: 'sse' (classic SSE+POST) or 'stream' (Streamable HTTP)")
	fs.Var(hf, "header", "Extra request header 'Key: Value' (repeatable)")
	fs.DurationVar(&cfg.PostTimeout, "post-timeout", 15*time.Second, "Timeout for POSTing a single outbound message")
	fs.DurationVar(&cfg.SSEHeaderTimeout, "sse-header-timeout", 15*time.Second, "Timeout for receiving SSE response headers")
	fs.BoolVar(&cfg.Reconnect, "reconnect", false, "Reconnect to the SSE endpoint after a transport error")
	fs.DurationVar(&cfg.ReconnectBackoff, "reconnect-backoff", 2*time.Second, "Initial backoff between reconnect attempts (doubles until 30s)")
	fs.BoolVar(&cfg.InsecureSkipVerify, "insecure-skip-verify", false, "Disable TLS certificate verification. DANGEROUS - only use for local development.")
	fs.BoolVar(&cfg.Debug, "debug", false, "Enable verbose logging to stderr")
	fs.BoolVar(&cfg.ShowVersion, "version", false, "Print version and exit")
	fs.Usage = func() {
		fmt.Fprintf(out, "Usage: %s --url <endpoint-url> [--transport sse|stream] [options]\n\n", binaryName)
		fmt.Fprintf(out, "Bridges an MCP stdio client (e.g. Claude Desktop) to a remote MCP server\n")
		fmt.Fprintf(out, "that exposes either the classic SSE+POST transport (default) or the\n")
		fmt.Fprintf(out, "Streamable HTTP transport (--transport stream).\n\n")
		fmt.Fprintf(out, "Options:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if cfg.URL == "" && !cfg.ShowVersion {
		fs.Usage()
		return nil, errors.New("missing required --url")
	}
	switch cfg.Transport {
	case TransportSSE, TransportStream:
		// ok
	default:
		return nil, fmt.Errorf("invalid --transport %q (must be %q or %q)", cfg.Transport, TransportSSE, TransportStream)
	}
	cfg.Headers = hf.headers
	if cfg.Headers == nil {
		cfg.Headers = http.Header{}
	}
	if cfg.ReconnectBackoff <= 0 {
		cfg.ReconnectBackoff = 2 * time.Second
	}
	return cfg, nil
}
