package config

import (
	"bytes"
	"errors"
	"flag"
	"testing"
	"time"
)

func TestParseMinimal(t *testing.T) {
	cfg, err := Parse("test", []string{"--url", "https://example.test/mcp"}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.URL != "https://example.test/mcp" {
		t.Errorf("URL = %q", cfg.URL)
	}
	if cfg.Transport != "sse" {
		t.Errorf("default Transport = %q, want %q", cfg.Transport, "sse")
	}
	if cfg.PostTimeout != 15*time.Second {
		t.Errorf("default PostTimeout = %v", cfg.PostTimeout)
	}
	if cfg.Reconnect {
		t.Errorf("Reconnect should default to false")
	}
}

func TestParseTransportStream(t *testing.T) {
	cfg, err := Parse("test", []string{
		"--url", "https://example.test/mcp",
		"--transport", "stream",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Transport != "stream" {
		t.Errorf("Transport = %q, want %q", cfg.Transport, "stream")
	}
}

func TestParseTransportInvalid(t *testing.T) {
	_, err := Parse("test", []string{
		"--url", "https://example.test/mcp",
		"--transport", "bogus",
	}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error for invalid --transport")
	}
}

func TestParseMultipleHeaders(t *testing.T) {
	cfg, err := Parse("test", []string{
		"--url", "https://example.test/mcp",
		"--header", "Authorization: Bearer abc",
		"--header", "X-Tenant: acme",
		"--header", "X-Tenant: acme-2",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := cfg.Headers.Get("Authorization"); got != "Bearer abc" {
		t.Errorf("Authorization = %q", got)
	}
	tenants := cfg.Headers.Values("X-Tenant")
	if len(tenants) != 2 || tenants[0] != "acme" || tenants[1] != "acme-2" {
		t.Errorf("X-Tenant values = %v", tenants)
	}
}

func TestParseMissingURL(t *testing.T) {
	_, err := Parse("test", []string{}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error for missing URL")
	}
}

func TestParseMalformedHeader(t *testing.T) {
	_, err := Parse("test", []string{"--url", "https://x/mcp", "--header", "no-colon"}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error for malformed header")
	}
}

func TestParseHelp(t *testing.T) {
	_, err := Parse("test", []string{"-h"}, &bytes.Buffer{})
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
}

func TestParseCustomDurations(t *testing.T) {
	cfg, err := Parse("test", []string{
		"--url", "https://x/mcp",
		"--post-timeout", "5s",
		"--sse-header-timeout", "20s",
		"--reconnect",
		"--reconnect-backoff", "500ms",
		"--insecure-skip-verify",
		"--debug",
	}, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.PostTimeout != 5*time.Second {
		t.Errorf("PostTimeout = %v", cfg.PostTimeout)
	}
	if cfg.SSEHeaderTimeout != 20*time.Second {
		t.Errorf("SSEHeaderTimeout = %v", cfg.SSEHeaderTimeout)
	}
	if !cfg.Reconnect || !cfg.InsecureSkipVerify || !cfg.Debug {
		t.Errorf("boolean flags not set: %+v", cfg)
	}
	if cfg.ReconnectBackoff != 500*time.Millisecond {
		t.Errorf("ReconnectBackoff = %v", cfg.ReconnectBackoff)
	}
}
