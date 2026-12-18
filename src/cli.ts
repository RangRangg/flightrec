#!/usr/bin/env node
import { existsSync } from "node:fs";
import path from "node:path";
import {
  DEFAULT_PROXY_HOST,
  DEFAULT_PROXY_PORT,
  startLlmProxy,
} from "./proxy/llm-proxy.js";
import { runMcpWrapper } from "./proxy/mcp-wrapper.js";
import {
  DEFAULT_API_HOST,
  DEFAULT_API_PORT,
  startApiServer,
} from "./server/api.js";
import { INLINE_BLOB_THRESHOLD_BYTES } from "./storage/blobs.js";
import { openRecorderDb, resolveRecorderPaths } from "./storage/db.js";

const VERSION = "0.1.1";

function printHelp(): void {
  console.log(`flightrec ${VERSION} - Agent Flight Recorder

Usage:
  flightrec init [dir]                    Initialize .flightrec/recorder.db (WAL) and .flightrec/blobs
  flightrec status [dir]                  Inspect SQLite pragmas, tables, and blob counts
  flightrec start [options]               Start LLM proxy (4141) + Web UI (4142) together
  flightrec wrap [options] -- <cmd> ...   Wrap a stdio MCP server, record tool_call/tool_res and file snapshots
  flightrec ui [options]                  Start only the Flight Recorder Web UI & API (default http://127.0.0.1:4142)
  flightrec --help                        Show this help message
  flightrec --version                     Show version

Start options (alias: proxy):
  --host <host>                           Bind address (default: ${DEFAULT_PROXY_HOST})
  --port <port>                           LLM proxy port (default: ${DEFAULT_PROXY_PORT})
  --ui-port <port>                        Web UI & API port (default: ${DEFAULT_API_PORT})
  --no-ui                                 Run only the LLM proxy without starting the Web UI server
  --dir <dir>                             Project root for .flightrec/ (default: current directory)
  --session <id>                          Attach recordings to an existing or custom session ID
  --name <label>                          Optional display label stored in session metadata

Wrap options:
  --dir <dir>                             Workspace root for .flightrec/ and snapshots (default: current directory)
  --session <id>                          Attach MCP events and snapshots to an existing or custom session ID
  --name <label>                          Optional display label stored in session metadata
  --no-snapshot                           Disable automatic workspace file snapshots after tool calls

UI options (alias: serve):
  --host <host>                           Bind address (default: ${DEFAULT_API_HOST})
  --port <port>                           Bind port (default: ${DEFAULT_API_PORT})
  --dir <dir>                             Project root for .flightrec/ (default: current directory)`);
}

function cmdInit(targetDir: string): void {
  const recorder = openRecorderDb(targetDir);
  try {
    const journalMode = recorder.db.pragma("journal_mode", { simple: true });
    const foreignKeys = recorder.db.pragma("foreign_keys", { simple: true });
    const tables = recorder.db
      .prepare(
        `SELECT name FROM sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
         ORDER BY name`,
      )
      .all() as Array<{ name: string }>;

    console.log(`Initialized flightrec storage at ${recorder.flightrecDir}`);
    console.log(`  database:        ${recorder.dbPath}`);
    console.log(`  blobs:           ${recorder.blobsDir} (inline < ${INLINE_BLOB_THRESHOLD_BYTES} bytes)`);
    console.log(`  journal_mode:    ${String(journalMode)}`);
    console.log(`  foreign_keys:    ${String(foreignKeys)}`);
    console.log(`  tables:          ${tables.map((t) => t.name).join(", ")}`);
  } finally {
    recorder.close();
  }
}

function cmdStatus(targetDir: string): void {
  const paths = resolveRecorderPaths(targetDir);
  if (!existsSync(paths.dbPath)) {
    console.error(`No recorder database found at ${paths.dbPath}. Run "flightrec init" first.`);
    process.exitCode = 1;
    return;
  }

  const recorder = openRecorderDb(targetDir);
  try {
    const journalMode = recorder.db.pragma("journal_mode", { simple: true });
    const foreignKeys = recorder.db.pragma("foreign_keys", { simple: true });
    const counts = {
      sessions: (recorder.db.prepare("SELECT COUNT(*) AS n FROM sessions").get() as { n: number }).n,
      events: (recorder.db.prepare("SELECT COUNT(*) AS n FROM events").get() as { n: number }).n,
      blobsInline: (
        recorder.db
          .prepare("SELECT COUNT(*) AS n FROM blobs WHERE storage_kind = 'inline'")
          .get() as { n: number }
      ).n,
      blobsFile: (
        recorder.db
          .prepare("SELECT COUNT(*) AS n FROM blobs WHERE storage_kind = 'file'")
          .get() as { n: number }
      ).n,
      fileSnapshots: (
        recorder.db.prepare("SELECT COUNT(*) AS n FROM file_snapshots").get() as { n: number }
      ).n,
    };

    console.log(`flightrec status (${path.resolve(targetDir)})`);
    console.log(`  database:        ${recorder.dbPath}`);
    console.log(`  journal_mode:    ${String(journalMode)}`);
    console.log(`  foreign_keys:    ${String(foreignKeys)}`);
    console.log(`  sessions:        ${counts.sessions}`);
    console.log(`  events:          ${counts.events}`);
    console.log(`  blobs:           ${counts.blobsInline} inline, ${counts.blobsFile} file`);
    console.log(`  file_snapshots:  ${counts.fileSnapshots}`);
  } finally {
    recorder.close();
  }
}

async function cmdStart(args: string[]): Promise<void> {
  let host = DEFAULT_PROXY_HOST;
  let port = DEFAULT_PROXY_PORT;
  let uiPort = DEFAULT_API_PORT;
  let startUi = true;
  let rootDir = process.cwd();
  let sessionId: string | undefined;
  let sessionName: string | undefined;

  for (let i = 0; i < args.length; i += 1) {
    const flag = args[i];
    const next = args[i + 1];
    if (flag === "--host" && next) {
      host = next;
      i += 1;
    } else if (flag === "--port" && next) {
      const parsed = Number(next);
      if (!Number.isInteger(parsed) || parsed < 0 || parsed > 65535) {
        throw new Error(`Invalid port: ${next}`);
      }
      port = parsed;
      i += 1;
    } else if (flag === "--ui-port" && next) {
      const parsed = Number(next);
      if (!Number.isInteger(parsed) || parsed < 0 || parsed > 65535) {
        throw new Error(`Invalid UI port: ${next}`);
      }
      uiPort = parsed;
      i += 1;
    } else if (flag === "--no-ui") {
      startUi = false;
    } else if (flag === "--dir" && next) {
      rootDir = next;
      i += 1;
    } else if (flag === "--session" && next) {
      sessionId = next;
      i += 1;
    } else if (flag === "--name" && next) {
      sessionName = next;
      i += 1;
    } else if (flag && !flag.startsWith("-")) {
      rootDir = flag;
    }
  }

  const proxy = await startLlmProxy({
    host,
    port,
    rootDir,
    sessionId,
    sessionName,
    onRecorded: (ev) => {
      const kind = ev.streaming ? "SSE" : "HTTP";
      const tok = `${ev.tokens.inputTokens ?? "?"}/${ev.tokens.outputTokens ?? "?"} tok [${ev.tokens.source}]`;
      console.log(
        `[#${ev.seq}] ${ev.provider} ${kind} ${ev.method} ${ev.path} -> ${ev.statusCode} (${ev.latencyMs}ms, ${tok})`,
      );
    },
  });

  let uiServer: Awaited<ReturnType<typeof startApiServer>> | null = null;
  if (startUi) {
    try {
      uiServer = await startApiServer({
        host,
        port: uiPort,
        recorder: proxy.recorder,
      });
    } catch (err) {
      await proxy.close();
      throw err;
    }
  }

  console.log(`flightrec LLM proxy listening on ${proxy.url}`);
  if (uiServer) {
    console.log(`flightrec Web UI listening on    ${uiServer.url}`);
  }
  console.log(`  session:     ${proxy.sessionId}`);
  console.log(`  database:    ${proxy.recorder.dbPath}`);
  console.log(`  OpenAI base: ${proxy.url}/openai`);
  console.log(`  Claude base: ${proxy.url}/anthropic`);

  const shutdown = async () => {
    if (uiServer) await uiServer.close();
    await proxy.close();
    process.exit(0);
  };
  process.once("SIGINT", () => void shutdown());
  process.once("SIGTERM", () => void shutdown());
}

async function cmdWrap(args: string[]): Promise<void> {
  let rootDir = process.cwd();
  let sessionId: string | undefined;
  let sessionName: string | undefined;
  let captureSnapshots = true;

  const dashIdx = args.indexOf("--");
  const optionArgs = dashIdx === -1 ? args : args.slice(0, dashIdx);
  let childTokens = dashIdx === -1 ? [] : args.slice(dashIdx + 1);

  for (let i = 0; i < optionArgs.length; i += 1) {
    const token = optionArgs[i];
    const next = optionArgs[i + 1];
    if (token === "--dir" && next) {
      rootDir = next;
      i += 1;
    } else if (token === "--session" && next) {
      sessionId = next;
      i += 1;
    } else if (token === "--name" && next) {
      sessionName = next;
      i += 1;
    } else if (token === "--no-snapshot") {
      captureSnapshots = false;
    } else if (token && !token.startsWith("-") && dashIdx === -1) {
      childTokens = optionArgs.slice(i);
      break;
    }
  }

  const command = childTokens[0];
  if (!command) {
    throw new Error('Missing child command. Usage: flightrec wrap [options] -- <command> [args...]');
  }
  const commandArgs = childTokens.slice(1);

  // Write wrapper notices to stderr so stdout stays strictly valid MCP JSON-RPC.
  const result = await runMcpWrapper({
    command,
    args: commandArgs,
    cwd: rootDir,
    rootDir,
    sessionId,
    sessionName,
    captureSnapshots,
    onToolEvent: (ev) => {
      if (ev.eventType === "tool_res") {
        const snapNote =
          ev.snapshots && ev.snapshots.length > 0
            ? `, ${ev.snapshots.length} file snapshot(s)`
            : "";
        process.stderr.write(
          `[flightrec] #${ev.seq} ${ev.toolName} (${ev.isError ? "error" : "ok"}, ${ev.durationMs ?? 0}ms${snapNote})\n`,
        );
      }
    },
  });

  process.exitCode = result.exitCode;
}

async function cmdUi(args: string[]): Promise<void> {
  let host = DEFAULT_API_HOST;
  let port = DEFAULT_API_PORT;
  let rootDir = process.cwd();

  for (let i = 0; i < args.length; i += 1) {
    const flag = args[i];
    const next = args[i + 1];
    if (flag === "--host" && next) {
      host = next;
      i += 1;
    } else if (flag === "--port" && next) {
      const parsed = Number(next);
      if (!Number.isInteger(parsed) || parsed < 0 || parsed > 65535) {
        throw new Error(`Invalid port: ${next}`);
      }
      port = parsed;
      i += 1;
    } else if (flag === "--dir" && next) {
      rootDir = next;
      i += 1;
    } else if (flag && !flag.startsWith("-")) {
      rootDir = flag;
    }
  }

  const api = await startApiServer({ host, port, rootDir });
  console.log(`flightrec Web UI and API listening on ${api.url}`);
  console.log(`  database: ${api.recorder.dbPath}`);

  const shutdown = async () => {
    await api.close();
    process.exit(0);
  };
  process.once("SIGINT", () => void shutdown());
  process.once("SIGTERM", () => void shutdown());
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const cmd = args[0] ?? "init";

  if (cmd === "-h" || cmd === "--help" || cmd === "help") {
    printHelp();
    return;
  }
  if (cmd === "-v" || cmd === "--version") {
    console.log(VERSION);
    return;
  }

  if (cmd === "init") {
    cmdInit(args[1] ?? process.cwd());
  } else if (cmd === "status") {
    cmdStatus(args[1] ?? process.cwd());
  } else if (cmd === "start" || cmd === "proxy") {
    await cmdStart(args.slice(1));
  } else if (cmd === "wrap") {
    await cmdWrap(args.slice(1));
  } else if (cmd === "ui" || cmd === "serve") {
    await cmdUi(args.slice(1));
  } else {
    console.error(`Unknown command: ${cmd}`);
    printHelp();
    process.exitCode = 2;
  }
}

void main().catch((err: unknown) => {
  console.error(`flightrec error: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(2);
});
