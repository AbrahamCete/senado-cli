# senado-cli

Standalone, zero-dependency Go 1.24 CLI and read-only stdio MCP server for Spain's Senate (**Senado de España**) official Open Data XML portal (`www.senado.es/web/ficopendataservlet`, CC-BY 4.0).

## Features

- **Zero external dependencies**: Go 1.24 standard library only, `CGO_ENABLED=0`, embedded `time/tzdata`, and Unix `SIGPIPE` handling.
- **Read-only keyless access**: HTTP `GET` only; no account, API key, cookies, sessions, or local state files.
- **Eight official Senado Open Data XML datasets**:
  - `sessions` (`tipoFich=14&legis=<L>`) — Plenary sessions
  - `committees` (`tipoFich=7&legis=<L>`) — Parliamentary committees
  - `initiatives` (`tipoFich=9&legis=<L>`) — Legislative initiatives
  - `senators` (`tipoFich=10`) — All historical senators since 1977 (filterable by `--legis`, `--group`, `--party`, `--query`)
  - `groups` (`tipoFich=4&legis=<L>`) — Parliamentary groups and constituent political parties
  - `agenda` (`tipoFich=19`) — Parliamentary agenda
  - `hemiciclo` (`tipoFich=20`) — Current hemiciclo seat snapshot (reports exact seat count verbatim without assuming 265 seats during Cortes transitions)
  - `organigrama` (`tipoFich=5`) — Senate administrative organizational chart
- **JSON-first CLI with terminal-safe `--human` output** and stable exit codes (`0/1/2/3`).
- **Hardened read-only stdio MCP server** (`senado mcp`) exposing 6 read-only tools with compact JSON framing, byte-bounded output queues, and strict JSON-RPC 2.0 validation.
- **Strict `robots.txt` compliance**: `https://www.senado.es/robots.txt` declares `Crawl-delay: 60`. `senado-cli` uses an honest descriptive User-Agent (`senado-cli/0.1 (+https://github.com/AbrahamCete/senado-cli)`), enforces a shared per-origin pacer (`>= 60s` between uncached outbound requests within a process), and maintains a bounded in-process read-through XML cache (10-minute TTL, max 16 entries, 8 MiB cap) so consecutive MCP queries reuse cached XML without hammering `www.senado.es`.

## Installation

Build from source (Go 1.24+):

```bash
CGO_ENABLED=0 go build -trimpath -o senado ./cmd/senado
```

Or download a pre-built release archive for Linux, macOS, or Windows (`amd64`/`arm64`) from GitHub Releases.

## CLI Usage

All data commands and `version` output JSON by default; add `--human` for terminal-safe human-readable output.

```bash
# Parliamentary groups and parties (Legislature XV by default)
senado groups --legis 15
senado groups --legis 15 --human

# Plenary sessions filtered by date range
senado sessions --legis 15 --from 2024-01-01 --until 2024-12-31 --limit 10

# Parliamentary committees
senado committees --legis 15 --query exteriores

# Legislative initiatives
senado initiatives --legis 15 --query presupuestos --limit 20

# Historical senators since 1977 (filtered client-side)
senado senators --legis 15 --group GPS --limit 25

# Parliamentary agenda
senado agenda --senator "García" --from 2025-01-01 --limit 20

# Current hemiciclo composition
senado hemiciclo --party PP --human

# Senate administrative organigrama
senado organigrama --level 1 --human

# Help and version
senado help
senado help sessions
senado version
```

### Exit Codes

| Code | Meaning |
|------|---------|
| `0`  | Success |
| `1`  | Upstream error, network error, rate limit (`403`/`429`), malformed XML, timeout, or stdout write error |
| `2`  | Invalid arguments, flags, or invalid `SENADO_BASE_URL` |
| `3`  | Requested upstream dataset not found (HTTP `404`) |

## MCP Server (`senado mcp`)

Start the read-only JSON-RPC 2.0 MCP server over stdin/stdout:

```json
{
  "command": "senado",
  "args": ["mcp"]
}
```

Exposed tools (all marked `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):

- `senado_list_sessions` (`legis`, `query`, `from`, `until`, `limit`)
- `senado_list_committees` (`legis`, `query`, `limit`)
- `senado_list_initiatives` (`legis`, `query`, `type`, `limit`)
- `senado_list_senators` (`legis`, `group`, `party`, `query`, `limit`)
- `senado_list_groups` (`legis`, `query`)
- `senado_list_agenda` (`query`, `senator`, `from`, `until`, `limit`)

## Data Source, Licensing & Known Upstream Quirks

- **Source & License**: Official Senado de España Open Data portal (`https://www.senado.es/web/ficopendataservlet`), published under **CC-BY 4.0** (attribution: Senado de España).
- **`robots.txt` `Crawl-delay: 60`**: Within a single process (`senado mcp` or the Go client), uncached outbound requests to `www.senado.es` are paced at least 60 seconds apart, while repeated queries for the same `tipoFich` dataset are served from the 10-minute in-process XML cache. Independent CLI invocations should be spaced externally.
- **`tipoFich=10` (Historical Senators)**: Contains all senators since 1977 in a single XML file; filtering is applied client-side. Some upstream records exhibit shifted XML columns (`procedLugar` / `grupoCod` / `grupoSiglas` / `grupoNombre`), which are preserved verbatim without dropping records.
- **`tipoFich=20` (Hemiciclo)**: Reports the exact seat count from the upstream XML snapshot verbatim without assuming 265 seats, adding an explicit note when fewer than 200 seats are present (for example during Cortes Generales dissolution or parliamentary transitions).
- **No fabricated values**: Missing or unparseable counts/dates are omitted (or flagged in `warnings`) rather than coerced to `0` or empty defaults.

## Network, Proxy & Security Hardening

- Standard `HTTPS_PROXY` / `HTTP_PROXY` environment variables are honored for real upstream traffic to `www.senado.es`.
- `SENADO_BASE_URL` is strictly restricted to loopback origins (`localhost`, `127.0.0.1`, `[::1]`) for local testing only; an explicitly empty or whitespace value fails closed with exit code `2`. Loopback overrides disable proxy usage (`Proxy: nil`) and enforce a loopback-only dialer.
- Redirects are restricted to exact same-origin, canonical path, and canonical query parity (max 4 hops).
- Responses are capped at 16 MiB and parsed with strict streaming stdlib `encoding/xml` (no entity expansion, full validation through `EOF`, depth/element/record caps).
- HTTP `403`, `429`, `404`, `500`, `502`, and `504` fail immediately with zero retries; only HTTP `503` (with absent or unambiguous `Retry-After <= 5s`) or transient network errors are retried at most once while honoring the per-origin pacer and request deadline.

## Testing

```bash
# Offline unit, CLI, MCP, and binary pipe/signal tests
go test -race -cover -count=1 ./...

# Opt-in live check (single lightweight request to tipoFich=4&legis=15 honoring robots.txt)
SENADO_LIVE=1 go test -v -count=1 -run TestLive ./...
```

## License

MIT — see [LICENSE](LICENSE). Data provided by Senado de España under CC-BY 4.0.
