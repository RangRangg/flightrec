# flightrec

Local-first Agent Flight Recorder for LLM traffic, MCP `stdio` tool calls, and workspace file mutations.

`flightrec` records agent runs into `.flightrec/recorder.db` (SQLite WAL mode) with SHA-256 content-addressable blobs, serves a lightweight timeline inspector UI, and supports forking and deterministic HTTP/SSE replay from any sequence number.

## Features

- **SQLite WAL + Content-Addressable Blobs (`src/storage/`):**
  - Stores `sessions`, `events`, `blobs`, and `file_snapshots` in `.flightrec/recorder.db` with `PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;`.
  - Deduplicates payloads by SHA-256: blobs smaller than `16 KB` are stored inline in `blobs.inline_data`; blobs `>= 16 KB` are written atomically to `.flightrec/blobs/<hash>`.
- **Zero-Delay HTTP/SSE LLM Proxy (`src/proxy/llm-proxy.ts`, default `127.0.0.1:4141`):**
  - Prefix routes `/openai/...` to `https://api.openai.com/...` and `/anthropic/...` to `https://api.anthropic.com/...`.
  - Forwards `Authorization`, `x-api-key`, `anthropic-version`, `Content-Type`, and request bodies verbatim, while redacting secret headers before storing metadata in SQLite.
  - Pipes SSE chunks to the client immediately without buffering delay while collecting a copy in memory for persistence, latency (`latencyMs` / `ttfbMs`), and token accounting (provider usage or byte-based fallback estimate).
- **Deterministic Replay & Session Forking (`src/engine/replay.ts`):**
  - Fork any session at sequence `N` via the Web UI or `POST /api/sessions/:id/fork`, copying events and remapped `file_snapshots` up to `N` inside a single SQLite transaction.
  - Replay recorded LLM responses with `X-FlightRec-Session: <fork-id>` and `X-FlightRec-Mode: replay` (returns `X-FlightRec-Replayed: true` up to `forkedAtSeq`, then falls through to the live upstream and records subsequent steps).
- **MCP Stdio Wrapper & Workspace Snapshots (`src/proxy/mcp-wrapper.ts`, `src/engine/snapshot.ts`):**
  - Wraps any `stdio` MCP server without polluting `stdout` (logs go to `stderr`).
  - Records JSON-RPC `tools/call` (`tool_call`) and responses (`tool_res`) with latency and error flags.
  - Hashes workspace files (ignoring `node_modules`, `.git`, `.flightrec`, and `dist`) to record `create`, `modify`, and `delete` diffs in `file_snapshots`.
- **Timeline Web UI & Read-Only API (`src/server/api.ts`, `public/index.html`, default `127.0.0.1:4142`):**
  - Zero-build-step HTML + Tailwind CDN + Vanilla JS dashboard with Aviation Logbook Light and Cockpit Slate Dark modes.
  - Session sidebar with search, chronological step timeline (`seq`, event badge, model/tool, latency bar, tokens), JSON request/response inspector, file snapshot before/after viewer, and one-click **Fork Session**.

## Requirements

- Node.js 20+
- npm

## Installation & Build

```bash
git clone https://github.com/RangRangg/flightrec.git
cd flightrec
npm install
npm run build
```

## Quick Start

### 1. Start LLM Proxy + Web UI Together

```bash
node dist/cli.js start --name demo-run
```

Default endpoints:
- LLM Proxy: `http://127.0.0.1:4141` (`/openai/...` and `/anthropic/...`)
- Web UI & API: `http://127.0.0.1:4142`

Point any OpenAI-compatible or Anthropic SDK / agent to the local proxy:

```bash
export OPENAI_BASE_URL="http://127.0.0.1:4141/openai/v1"
export ANTHROPIC_BASE_URL="http://127.0.0.1:4141/anthropic"
```

Quick `curl` test against the OpenAI route:

```bash
curl -X POST http://127.0.0.1:4141/openai/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $OPENAI_API_KEY" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Ping"}]}'
```

Open `http://127.0.0.1:4142` to inspect recorded sessions, payloads, latency, tokens, and file diffs.

### 2. Wrap a Stdio MCP Server

```bash
node dist/cli.js wrap --name fs-agent -- npx -y @modelcontextprotocol/server-filesystem .
```

All `tools/call` invocations, tool responses, and workspace file diffs are stored in `.flightrec/recorder.db`.

### 3. Replay a Forked Session

1. Click any step in the Web UI and press **Fork Session** (or call `POST /api/sessions/<id>/fork` with `{"seq": 2}`).
2. Send subsequent requests with the fork ID and replay header:

```bash
curl -i -X POST http://127.0.0.1:4141/openai/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $OPENAI_API_KEY" \
  -H "X-FlightRec-Session: <fork-session-id>" \
  -H "X-FlightRec-Mode: replay" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Ping"}]}'
```

Steps up to `forkedAtSeq` return immediately with `X-FlightRec-Replayed: true`; calls past `forkedAtSeq` pass through to the live upstream and append new events to the forked session.

## CLI Reference

```text
flightrec init [dir]                    Initialize .flightrec/recorder.db (WAL) and .flightrec/blobs
flightrec status [dir]                  Inspect SQLite pragmas, tables, and blob counts
flightrec start [options]               Start LLM proxy (4141) + Web UI (4142) together
flightrec wrap [options] -- <cmd> ...   Wrap a stdio MCP server, record tool_call/tool_res and file snapshots
flightrec ui [options]                  Start only the Flight Recorder Web UI & API (default http://127.0.0.1:4142)
flightrec --help                        Show help
flightrec --version                     Show version
```

Common options:
- `start`: `--host`, `--port` (default `4141`), `--ui-port` (default `4142`), `--no-ui`, `--dir`, `--session`, `--name`
- `wrap`: `--dir`, `--session`, `--name`, `--no-snapshot`
- `ui`: `--host`, `--port` (default `4142`), `--dir`

## Local API Endpoints (`127.0.0.1:4142`)

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/` | Serves `public/index.html` |
| `GET` | `/api/health` | Health check and active SQLite DB path |
| `GET` | `/api/sessions` | Lists recorded sessions with event, token, latency, and snapshot totals |
| `GET` | `/api/sessions/:id/events` | Lists ordered events and linked file snapshots for a session |
| `GET` | `/api/sessions/:id/snapshots` | Lists all `file_snapshots` rows for a session |
| `GET` | `/api/blobs/:hash` | Returns CAS blob metadata and parsed content (append `?raw=1` for raw bytes) |
| `POST` | `/api/sessions/:id/fork` | Forks a session at `seq` (`from_seq` alias accepted) into a new session |

Non-loopback `Origin` headers receive HTTP `403`.

## Project Layout

```text
flightrec/
├── package.json
├── tsconfig.json
├── public/
│   └── index.html              # Timeline & inspector dashboard
├── src/
│   ├── cli.ts                  # CLI entrypoint (init, status, start, wrap, ui)
│   ├── storage/
│   │   ├── db.ts               # SQLite WAL initialization & schema
│   │   └── blobs.ts            # SHA-256 CAS (<16KB inline, >=16KB file)
│   ├── proxy/
│   │   ├── llm-proxy.ts        # HTTP/SSE reverse proxy + replay mode (4141)
│   │   └── mcp-wrapper.ts      # JSON-RPC stdio interceptor for MCP servers
│   ├── engine/
│   │   ├── snapshot.ts         # Workspace file hasher & diff recorder
│   │   └── replay.ts           # Transactional session fork & replay lookup
│   └── server/
│       └── api.ts              # Local read/fork API + static UI server (4142)
└── tests/
    └── flightrec.test.mjs      # End-to-end storage, proxy, MCP, API & replay tests
```

## Development & Tests

```bash
npm run typecheck
npm run build
npm test
```

## License

MIT. See [LICENSE](./LICENSE).
