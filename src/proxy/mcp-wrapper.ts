import { spawn, type ChildProcessByStdio } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import path from "node:path";
import type { Readable, Writable } from "node:stream";
import { SnapshotEngine, type RecordedFileSnapshot } from "../engine/snapshot.js";
import { BlobStore } from "../storage/blobs.js";
import { openRecorderDb, type RecorderDb } from "../storage/db.js";

export interface McpWrapperOptions {
  command: string;
  args?: string[];
  cwd?: string;
  env?: NodeJS.ProcessEnv;
  rootDir?: string;
  recorder?: RecorderDb;
  sessionId?: string;
  sessionName?: string;
  input?: Readable;
  output?: Writable;
  captureSnapshots?: boolean;
  onToolEvent?: (event: RecordedMcpEvent) => void;
}

export interface RecordedMcpEvent {
  sessionId: string;
  seq: number;
  eventId: number;
  eventType: "tool_call" | "tool_res";
  toolName: string;
  rpcId: string;
  durationMs: number | null;
  isError?: boolean;
  payloadBlobHash: string;
  snapshots?: RecordedFileSnapshot[];
}

export interface McpWrapperResult {
  sessionId: string;
  exitCode: number;
  signal: NodeJS.Signals | null;
  eventsRecorded: number;
  snapshotsRecorded: number;
}

interface PendingToolCall {
  toolName: string;
  startedAt: number;
  callEventId: number;
}

interface JsonRpcMessage {
  jsonrpc?: string;
  id?: string | number | null;
  method?: string;
  params?: Record<string, unknown>;
  result?: Record<string, unknown>;
  error?: Record<string, unknown>;
}

function resolveWindowsExecutable(command: string): { cmd: string; useCmdShim: boolean } {
  if (process.platform !== "win32") {
    return { cmd: command, useCmdShim: false };
  }
  const lower = command.toLowerCase();
  if (lower.endsWith(".cmd") || lower.endsWith(".bat")) {
    return { cmd: command, useCmdShim: true };
  }
  if (path.isAbsolute(command) || command.includes("\\") || command.includes("/")) {
    return { cmd: command, useCmdShim: false };
  }
  const pathEnv = process.env.PATH ?? "";
  const pathext = (process.env.PATHEXT ?? ".EXE;.CMD;.BAT").split(";").filter(Boolean);
  for (const dir of pathEnv.split(path.delimiter)) {
    if (!dir) continue;
    const direct = path.join(dir, command);
    if (existsSync(direct)) {
      return { cmd: direct, useCmdShim: /\.(cmd|bat)$/i.test(direct) };
    }
    for (const ext of pathext) {
      const candidate = path.join(dir, `${command}${ext.toLowerCase()}`);
      if (existsSync(candidate)) {
        return { cmd: candidate, useCmdShim: /\.(cmd|bat)$/i.test(candidate) };
      }
    }
  }
  return { cmd: command, useCmdShim: false };
}

function ensureSession(
  recorder: RecorderDb,
  commandLine: string,
  explicitId?: string,
  sessionName?: string,
): string {
  const sessionId = explicitId ?? `sess-${randomUUID()}`;
  const existing = recorder.db
    .prepare("SELECT id FROM sessions WHERE id = ?")
    .get(sessionId) as { id: string } | undefined;

  if (!existing) {
    const meta: Record<string, unknown> = { component: "mcp-wrapper" };
    if (sessionName?.trim()) meta.label = sessionName.trim();
    recorder.db
      .prepare(
        `INSERT INTO sessions (id, started_at, cwd, command, status, metadata_json)
         VALUES (?, ?, ?, ?, 'running', ?)`,
      )
      .run(
        sessionId,
        new Date().toISOString(),
        recorder.rootDir,
        commandLine,
        JSON.stringify(meta),
      );
  }
  return sessionId;
}

function createLineReader(stream: Readable, onLine: (rawLine: string) => void): void {
  let buffer = "";
  stream.on("data", (chunk: Buffer | string) => {
    buffer += typeof chunk === "string" ? chunk : chunk.toString("utf8");
    let newlineIdx = buffer.indexOf("\n");
    while (newlineIdx !== -1) {
      const line = buffer.slice(0, newlineIdx);
      buffer = buffer.slice(newlineIdx + 1);
      onLine(line);
      newlineIdx = buffer.indexOf("\n");
    }
  });
  stream.on("end", () => {
    if (buffer.length > 0) {
      onLine(buffer);
      buffer = "";
    }
  });
}

function tryParseJsonRpc(line: string): JsonRpcMessage | null {
  const trimmed = line.trim();
  if (!trimmed.startsWith("{")) return null;
  try {
    const parsed = JSON.parse(trimmed) as unknown;
    return parsed && typeof parsed === "object" ? (parsed as JsonRpcMessage) : null;
  } catch {
    return null;
  }
}

export async function runMcpWrapper(options: McpWrapperOptions): Promise<McpWrapperResult> {
  const args = options.args ?? [];
  const cwd = path.resolve(options.cwd ?? options.rootDir ?? process.cwd());
  const ownsRecorder = !options.recorder;
  const recorder = options.recorder ?? openRecorderDb(options.rootDir ?? cwd);
  const blobStore = new BlobStore(recorder);
  const commandLine = [options.command, ...args].join(" ");
  const sessionId = ensureSession(recorder, commandLine, options.sessionId, options.sessionName);

  const captureSnapshots = options.captureSnapshots ?? true;
  const snapshotEngine = captureSnapshots
    ? new SnapshotEngine(recorder, { rootDir: cwd })
    : null;
  if (snapshotEngine) {
    snapshotEngine.captureBaseline();
  }

  let nextSeq =
    ((
      recorder.db
        .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM events WHERE session_id = ?")
        .get(sessionId) as { max_seq: number }
    )?.max_seq ?? 0) + 1;

  const insertEventStmt = recorder.db.prepare(
    `INSERT INTO events (
       session_id, seq, timestamp, event_type, actor, summary, payload_blob_hash, duration_ms
     ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
  );

  const pendingCalls = new Map<string, PendingToolCall>();
  let eventsRecorded = 0;
  let snapshotsRecorded = 0;

  const resolved = resolveWindowsExecutable(options.command);
  const spawnCmd = resolved.useCmdShim ? "cmd.exe" : resolved.cmd;
  const spawnArgs = resolved.useCmdShim ? ["/c", resolved.cmd, ...args] : args;

  const child: ChildProcessByStdio<Writable, Readable, null> = spawn(spawnCmd, spawnArgs, {
    cwd,
    env: options.env ?? process.env,
    stdio: ["pipe", "pipe", "inherit"],
    windowsHide: true,
  });

  const input = options.input ?? process.stdin;
  const output = options.output ?? process.stdout;

  // Forward upstream JSON-RPC lines to child stdin and record MCP tools/call requests.
  createLineReader(input, (rawLine) => {
    const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
    if (!child.stdin.destroyed && !child.stdin.writableEnded) {
      child.stdin.write(`${line}\n`);
    }

    const msg = tryParseJsonRpc(line);
    if (!msg || msg.method !== "tools/call") return;

    const toolName =
      typeof msg.params?.name === "string" ? msg.params.name : "unknown_tool";
    const rpcId = msg.id !== undefined && msg.id !== null ? String(msg.id) : "";
    const envelope = {
      rpcId: msg.id ?? null,
      method: msg.method,
      toolName,
      arguments: msg.params?.arguments ?? {},
      raw: msg,
    };
    const blob = blobStore.put(JSON.stringify(envelope), "application/json");
    const seq = nextSeq;
    nextSeq += 1;

    const info = insertEventStmt.run(
      sessionId,
      seq,
      new Date().toISOString(),
      "tool_call",
      toolName,
      `tools/call ${toolName}`,
      blob.hash,
      null,
    );
    const eventId = Number(info.lastInsertRowid);
    eventsRecorded += 1;

    if (rpcId) {
      pendingCalls.set(rpcId, {
        toolName,
        startedAt: performance.now(),
        callEventId: eventId,
      });
    }

    options.onToolEvent?.({
      sessionId,
      seq,
      eventId,
      eventType: "tool_call",
      toolName,
      rpcId,
      durationMs: null,
      payloadBlobHash: blob.hash,
    });
  });

  input.on("end", () => {
    if (!child.stdin.destroyed && !child.stdin.writableEnded) {
      child.stdin.end();
    }
  });

  // Forward child stdout lines straight to the MCP client and record matching tool_res responses.
  createLineReader(child.stdout, (rawLine) => {
    const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
    if (!output.writableEnded) {
      output.write(`${line}\n`);
    }

    const msg = tryParseJsonRpc(line);
    if (!msg || msg.id === undefined || msg.id === null) return;
    const rpcId = String(msg.id);
    const pending = pendingCalls.get(rpcId);
    if (!pending) return;
    pendingCalls.delete(rpcId);

    const durationMs = Math.max(0, Math.round(performance.now() - pending.startedAt));
    const isError = Boolean(msg.error || msg.result?.isError === true);
    const envelope = {
      rpcId: msg.id,
      toolName: pending.toolName,
      callEventId: pending.callEventId,
      durationMs,
      isError,
      result: msg.result ?? null,
      error: msg.error ?? null,
    };
    const blob = blobStore.put(JSON.stringify(envelope), "application/json");
    const seq = nextSeq;
    nextSeq += 1;

    const statusWord = isError ? "error" : "ok";
    const info = insertEventStmt.run(
      sessionId,
      seq,
      new Date().toISOString(),
      "tool_res",
      pending.toolName,
      `tool_res ${pending.toolName} (${statusWord}, ${durationMs}ms)`,
      blob.hash,
      durationMs,
    );
    const eventId = Number(info.lastInsertRowid);
    eventsRecorded += 1;

    let snapshots: RecordedFileSnapshot[] | undefined;
    if (snapshotEngine) {
      snapshots = snapshotEngine.captureChanges(sessionId, seq, eventId);
      snapshotsRecorded += snapshots.length;
    }

    options.onToolEvent?.({
      sessionId,
      seq,
      eventId,
      eventType: "tool_res",
      toolName: pending.toolName,
      rpcId,
      durationMs,
      isError,
      payloadBlobHash: blob.hash,
      snapshots,
    });
  });

  const onSigInt = () => child.kill("SIGINT");
  const onSigTerm = () => child.kill("SIGTERM");
  process.once("SIGINT", onSigInt);
  process.once("SIGTERM", onSigTerm);

  const exitInfo = await new Promise<{ code: number; signal: NodeJS.Signals | null }>(
    (resolve, reject) => {
      child.on("error", reject);
      child.on("close", (code, signal) => {
        resolve({ code: code ?? (signal ? 1 : 0), signal });
      });
    },
  ).finally(() => {
    process.off("SIGINT", onSigInt);
    process.off("SIGTERM", onSigTerm);
  });

  if (recorder.db.open) {
    const finalStatus = exitInfo.code === 0 ? "completed" : "failed";
    recorder.db
      .prepare("UPDATE sessions SET ended_at = ?, status = ? WHERE id = ?")
      .run(new Date().toISOString(), finalStatus, sessionId);
  }
  if (ownsRecorder) {
    recorder.close();
  }

  return {
    sessionId,
    exitCode: exitInfo.code,
    signal: exitInfo.signal,
    eventsRecorded,
    snapshotsRecorded,
  };
}
