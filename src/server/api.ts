import { existsSync, readFileSync } from "node:fs";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { forkSessionAtSeq, type ForkResultDto } from "../engine/replay.js";
import { BlobStore } from "../storage/blobs.js";
import {
  openRecorderDb,
  type EventRow,
  type FileSnapshotRow,
  type RecorderDb,
  type SessionRow,
} from "../storage/db.js";

export { forkSessionAtSeq, type ForkResultDto };

export const DEFAULT_API_HOST = "127.0.0.1";
export const DEFAULT_API_PORT = 4142;

export interface ApiServerOptions {
  host?: string;
  port?: number;
  rootDir?: string;
  recorder?: RecorderDb;
  publicDir?: string;
}

export interface RunningApiServer {
  url: string;
  host: string;
  port: number;
  recorder: RecorderDb;
  server: http.Server;
  close: () => Promise<void>;
}

export interface SessionSummaryDto {
  id: string;
  startedAt: string;
  endedAt: string | null;
  cwd: string;
  command: string | null;
  status: string;
  metadata: Record<string, unknown> | null;
  eventCount: number;
  snapshotCount: number;
  totalTokens: number;
  totalLatencyMs: number;
}

export interface EventDetailDto {
  id: number;
  sessionId: string;
  seq: number;
  timestamp: string;
  eventType: string;
  actor: string | null;
  summary: string | null;
  payloadBlobHash: string | null;
  durationMs: number | null;
  modelOrTool: string | null;
  statusCode: number | null;
  streaming: boolean;
  isError: boolean;
  tokens: {
    inputTokens: number | null;
    outputTokens: number | null;
    totalTokens: number | null;
    source: string | null;
  } | null;
  requestBlobHash: string | null;
  responseBlobHash: string | null;
  snapshots: Array<{
    id: number;
    filePath: string;
    operation: string;
    beforeBlobHash: string | null;
    afterBlobHash: string | null;
    createdAt: string;
  }>;
}

function isLoopbackOrigin(origin: string | undefined): boolean {
  if (!origin) return true;
  try {
    const parsed = new URL(origin);
    return (
      parsed.hostname === "localhost" ||
      parsed.hostname === "127.0.0.1" ||
      parsed.hostname === "::1" ||
      parsed.hostname === "[::1]"
    );
  } catch {
    return false;
  }
}

function resolveIndexHtmlPath(explicitPublicDir?: string): string {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    explicitPublicDir ? path.join(explicitPublicDir, "index.html") : null,
    path.resolve(here, "../../public/index.html"),
    path.resolve(process.cwd(), "public/index.html"),
  ].filter((p): p is string => Boolean(p));

  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  throw new Error(`UI file public/index.html not found (checked: ${candidates.join(", ")})`);
}

function parseJsonSafe(raw: string | null): Record<string, unknown> | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    req.on("data", (chunk: Buffer | string) => {
      const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
      total += buf.byteLength;
      if (total > 1024 * 1024) {
        reject(new Error("Request body exceeds 1 MiB limit"));
        req.destroy();
        return;
      }
      chunks.push(buf);
    });
    req.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8").trim();
      if (!text) {
        resolve({});
        return;
      }
      try {
        const parsed = JSON.parse(text) as unknown;
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          reject(new Error("Request body must be a JSON object"));
          return;
        }
        resolve(parsed as Record<string, unknown>);
      } catch {
        reject(new Error("Invalid JSON request body"));
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
  });
  res.end(JSON.stringify(body));
}

function extractEnvelopeMeta(
  blobStore: BlobStore,
  blobHash: string | null,
): Record<string, unknown> | null {
  if (!blobHash) return null;
  try {
    const meta = blobStore.getMeta(blobHash);
    // Avoid parsing giant non-JSON blobs during list views.
    if (!meta || meta.sizeBytes > 2 * 1024 * 1024) return null;
    const raw = blobStore.get(blobHash);
    if (!raw) return null;
    return parseJsonSafe(raw.toString("utf8"));
  } catch {
    return null;
  }
}

function extractTokenTotal(env: Record<string, unknown> | null): number {
  const tokens = env?.tokens as Record<string, unknown> | undefined;
  if (!tokens || typeof tokens !== "object") return 0;
  if (typeof tokens.totalTokens === "number") return tokens.totalTokens;
  const i = typeof tokens.inputTokens === "number" ? tokens.inputTokens : 0;
  const o = typeof tokens.outputTokens === "number" ? tokens.outputTokens : 0;
  return i + o;
}

export function listSessions(recorder: RecorderDb): SessionSummaryDto[] {
  const blobStore = new BlobStore(recorder);
  const rows = recorder.db
    .prepare(
      `SELECT id, started_at, ended_at, cwd, command, status, metadata_json
       FROM sessions
       ORDER BY started_at DESC, id DESC`,
    )
    .all() as SessionRow[];

  const evStmt = recorder.db.prepare(
    `SELECT payload_blob_hash, duration_ms FROM events WHERE session_id = ?`,
  );
  const snapCountStmt = recorder.db.prepare(
    `SELECT COUNT(*) AS n FROM file_snapshots WHERE session_id = ?`,
  );

  return rows.map((row) => {
    const events = evStmt.all(row.id) as Array<{
      payload_blob_hash: string | null;
      duration_ms: number | null;
    }>;
    const snapCount = (snapCountStmt.get(row.id) as { n: number }).n;

    let totalTokens = 0;
    let totalLatencyMs = 0;
    for (const ev of events) {
      if (typeof ev.duration_ms === "number") totalLatencyMs += ev.duration_ms;
      const env = extractEnvelopeMeta(blobStore, ev.payload_blob_hash);
      totalTokens += extractTokenTotal(env);
    }

    return {
      id: row.id,
      startedAt: row.started_at,
      endedAt: row.ended_at,
      cwd: row.cwd,
      command: row.command,
      status: row.status,
      metadata: parseJsonSafe(row.metadata_json),
      eventCount: events.length,
      snapshotCount: snapCount,
      totalTokens,
      totalLatencyMs,
    };
  });
}

export function listSessionEvents(recorder: RecorderDb, sessionId: string): EventDetailDto[] | null {
  const exists = recorder.db
    .prepare("SELECT id FROM sessions WHERE id = ?")
    .get(sessionId) as { id: string } | undefined;
  if (!exists) return null;

  const blobStore = new BlobStore(recorder);
  const rows = recorder.db
    .prepare(
      `SELECT id, session_id, seq, timestamp, event_type, actor, summary, payload_blob_hash, duration_ms
       FROM events
       WHERE session_id = ?
       ORDER BY seq ASC, id ASC`,
    )
    .all(sessionId) as EventRow[];

  const snapRows = recorder.db
    .prepare(
      `SELECT id, session_id, seq, event_id, file_path, operation, before_blob_hash, after_blob_hash, created_at
       FROM file_snapshots
       WHERE session_id = ?
       ORDER BY seq ASC, id ASC`,
    )
    .all(sessionId) as FileSnapshotRow[];

  const snapsByEventId = new Map<number, FileSnapshotRow[]>();
  for (const s of snapRows) {
    if (s.event_id !== null) {
      if (!snapsByEventId.has(s.event_id)) snapsByEventId.set(s.event_id, []);
      snapsByEventId.get(s.event_id)!.push(s);
    }
  }

  return rows.map((row) => {
    const env = extractEnvelopeMeta(blobStore, row.payload_blob_hash);
    const rawTokens = env?.tokens as Record<string, unknown> | undefined;
    const tokens =
      rawTokens && typeof rawTokens === "object"
        ? {
            inputTokens: typeof rawTokens.inputTokens === "number" ? rawTokens.inputTokens : null,
            outputTokens: typeof rawTokens.outputTokens === "number" ? rawTokens.outputTokens : null,
            totalTokens: typeof rawTokens.totalTokens === "number" ? rawTokens.totalTokens : null,
            source: typeof rawTokens.source === "string" ? rawTokens.source : null,
          }
        : null;

    const modelOrTool =
      (typeof env?.model === "string" ? env.model : null) ??
      (typeof env?.toolName === "string" ? env.toolName : null) ??
      row.actor;

    const statusCode = typeof env?.statusCode === "number" ? env.statusCode : null;
    const streaming = env?.streaming === true || row.event_type === "llm_stream";
    const isError =
      env?.isError === true ||
      Boolean(env?.error) ||
      row.event_type === "llm_error" ||
      (statusCode !== null && statusCode >= 400);

    const linkedSnaps = (snapsByEventId.get(row.id) ?? []).map((s) => ({
      id: s.id,
      filePath: s.file_path,
      operation: s.operation,
      beforeBlobHash: s.before_blob_hash,
      afterBlobHash: s.after_blob_hash,
      createdAt: s.created_at,
    }));

    return {
      id: row.id,
      sessionId: row.session_id,
      seq: row.seq,
      timestamp: row.timestamp,
      eventType: row.event_type,
      actor: row.actor,
      summary: row.summary,
      payloadBlobHash: row.payload_blob_hash,
      durationMs: row.duration_ms,
      modelOrTool,
      statusCode,
      streaming,
      isError,
      tokens,
      requestBlobHash: typeof env?.requestBlobHash === "string" ? env.requestBlobHash : null,
      responseBlobHash: typeof env?.responseBlobHash === "string" ? env.responseBlobHash : null,
      snapshots: linkedSnaps,
    };
  });
}

function isProbablyUtf8(buf: Buffer): boolean {
  const sample = buf.subarray(0, Math.min(buf.byteLength, 2048));
  for (const byte of sample) {
    if (byte === 0) return false;
  }
  return true;
}

export async function startApiServer(options: ApiServerOptions = {}): Promise<RunningApiServer> {
  const host = options.host ?? DEFAULT_API_HOST;
  const port = options.port ?? DEFAULT_API_PORT;
  const ownsRecorder = !options.recorder;
  const recorder = options.recorder ?? openRecorderDb(options.rootDir);
  const blobStore = new BlobStore(recorder);
  const indexHtmlPath = resolveIndexHtmlPath(options.publicDir);

  const server = http.createServer(async (req, res) => {
    const origin = req.headers.origin;
    if (origin && !isLoopbackOrigin(origin)) {
      sendJson(res, 403, { error: "Cross-origin requests are blocked on loopback API server" });
      return;
    }

    const method = (req.method ?? "GET").toUpperCase();
    const url = new URL(req.url ?? "/", `http://${host}`);
    const pathname = url.pathname;

    try {
      if (method === "GET" && (pathname === "/" || pathname === "/index.html")) {
        const html = readFileSync(indexHtmlPath, "utf8");
        res.writeHead(200, {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "no-store",
        });
        res.end(html);
        return;
      }

      if (method === "GET" && pathname === "/api/health") {
        sendJson(res, 200, { status: "ok", dbPath: recorder.dbPath });
        return;
      }

      if (method === "GET" && pathname === "/api/sessions") {
        sendJson(res, 200, { sessions: listSessions(recorder) });
        return;
      }

      const eventsMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/events$/);
      if (method === "GET" && eventsMatch?.[1]) {
        const sessionId = decodeURIComponent(eventsMatch[1]);
        const events = listSessionEvents(recorder, sessionId);
        if (!events) {
          sendJson(res, 404, { error: `Session "${sessionId}" not found` });
          return;
        }
        sendJson(res, 200, { sessionId, events });
        return;
      }

      const snapsMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/snapshots$/);
      if (method === "GET" && snapsMatch?.[1]) {
        const sessionId = decodeURIComponent(snapsMatch[1]);
        const exists = recorder.db
          .prepare("SELECT id FROM sessions WHERE id = ?")
          .get(sessionId);
        if (!exists) {
          sendJson(res, 404, { error: `Session "${sessionId}" not found` });
          return;
        }
        const snapshots = recorder.db
          .prepare(
            `SELECT id, session_id, seq, event_id, file_path, operation, before_blob_hash, after_blob_hash, created_at
             FROM file_snapshots
             WHERE session_id = ?
             ORDER BY seq ASC, id ASC`,
          )
          .all(sessionId);
        sendJson(res, 200, { sessionId, snapshots });
        return;
      }

      const forkMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/fork$/);
      if (method === "POST" && forkMatch?.[1]) {
        const sessionId = decodeURIComponent(forkMatch[1]);
        const body = await readJsonBody(req);
        const seq = Number(body.seq ?? body.from_seq);
        const label =
          typeof body.label === "string"
            ? body.label
            : typeof body.name === "string"
              ? body.name
              : undefined;
        try {
          const result = forkSessionAtSeq(recorder, sessionId, seq, label);
          sendJson(res, 201, result);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          const status = msg.includes("not found") ? 404 : 400;
          sendJson(res, status, { error: msg });
        }
        return;
      }

      const blobMatch = pathname.match(/^\/api\/blobs\/([a-f0-9]{64})$/);
      if (method === "GET" && blobMatch?.[1]) {
        const hash = blobMatch[1];
        const meta = blobStore.getMeta(hash);
        if (!meta) {
          sendJson(res, 404, { error: `Blob "${hash}" not found` });
          return;
        }
        const data = blobStore.get(hash);
        if (!data) {
          sendJson(res, 404, { error: `Blob "${hash}" not found` });
          return;
        }
        if (url.searchParams.get("raw") === "1") {
          res.writeHead(200, {
            "content-type": meta.mimeType ?? "application/octet-stream",
            "content-length": String(data.byteLength),
            "cache-control": "public, max-age=31536000, immutable",
          });
          res.end(data);
          return;
        }

        const utf8 = isProbablyUtf8(data);
        const text = utf8 ? data.toString("utf8") : null;
        let json: unknown = null;
        if (text !== null) {
          const trimmed = text.trim();
          if (
            (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
            (trimmed.startsWith("[") && trimmed.endsWith("]"))
          ) {
            try {
              json = JSON.parse(trimmed);
            } catch {
              json = null;
            }
          }
        }

        sendJson(res, 200, {
          ...meta,
          encoding: utf8 ? "utf8" : "base64",
          json,
          text,
          base64: utf8 ? null : data.toString("base64"),
        });
        return;
      }

      sendJson(res, 404, { error: "Not found" });
    } catch (err) {
      sendJson(res, 500, {
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => resolve());
  });

  const bound = server.address() as AddressInfo;
  const url = `http://${host}:${bound.port}`;

  let closed = false;
  const close = async (): Promise<void> => {
    if (closed) return;
    closed = true;
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
    if (ownsRecorder) {
      recorder.close();
    }
  };

  return {
    url,
    host,
    port: bound.port,
    recorder,
    server,
    close,
  };
}
