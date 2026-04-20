# Contributing

Thanks for considering a contribution. This project is deliberately small — the goal is a single, boring, reliable binary that bridges two MCP transports. Patches that move it closer to that goal are very welcome.

By participating in this project you agree to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).

## Getting started

1. Fork and clone the repository.
2. Install Go 1.22 or newer.
3. Build and test:

   ```bash
   go build ./...
   go test ./...
   ```

The integration tests in `internal/bridge` and `internal/transport/httpstream` spin up in-process HTTP servers — no external services are needed.

## Ground rules

- **Keep dependencies at zero.** The standard library is enough for everything here. If you think you need a dependency, open an issue first to discuss.
- **Preserve cross-platform support.** Windows, macOS, and Linux all matter. Avoid `syscall`-only code; stick to `os` and `net/http`.
- **Tests travel with changes.** New parsers get unit tests. New orchestration gets an integration test against the mock SSE server.
- **Respect the public surface.** `cmd/mcp-claude-bridge/main.go` owns flag parsing and signals; `internal/bridge` owns orchestration; `internal/stdio` owns stdio framing; `internal/sse` owns SSE parsing; `internal/transport` defines the `Transport`/`Session` interface that the bridge drives. Concrete transports live as siblings under `internal/transport/` (e.g. `ssehttp`, `httpstream`). To add a new remote protocol, implement `transport.Transport` in a new sibling package and wire it up in `main.buildTransport` — do not extend the `bridge` package with protocol-specific code.
- **No hardcoded org or URL references in Go code.** The module path is deliberately neutral (`mcp-claude-bridge`) so forks don't need to rewrite `import` statements. Don't reintroduce `github.com/...` paths into `.go` files.
- **Small PRs.** One logical change per PR, with a clear description of the problem and the approach.

## Reporting bugs

Open an issue using the bug report template with:

- What you ran (`mcp-claude-bridge` flags, Claude Desktop config entry)
- What you expected to happen
- What actually happened (with `--debug` logs if possible — scrub auth headers first)
- OS and Go version

## Security issues

Please do not report security issues in public issues. See [SECURITY.md](SECURITY.md).

## Code style

- `gofmt` / `goimports` are required.
- `go vet ./...` must pass.
- Comments explain *why* something surprising is done, not what the code is doing.

## Commit messages

- Use the imperative mood: "add reconnect backoff" not "added".
- Mention the package if the change is localized: `bridge: reset backoff after a successful connect`.
- Reference issue numbers in the body, not the subject line.
