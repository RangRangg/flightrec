import { randomUUID } from "node:crypto";
import http, { type IncomingHttpHeaders, type IncomingMessage, type ServerResponse } from "node:http";
import https from "node:https";
import type { AddressInfo } from "node:net";
import { brotliDecompressSync, gunzipSync, inflateSync } from "node:zlib";
import { lookupReplayLlmResponse } from "../engine/replay.js";
import { BlobStore } from "../storage/blobs.js";
import { openRecorderDb, type RecorderDb } from "../storage/db.js";

export type LlmProvider = "openai" | "anthropic";

export interface ProviderUpstreams {
  openai: string;
  anthropic: string;
}

export interface TokenMetrics {
  inputTokens: number | null;
  outputTokens: number | null;
  totalTokens: number | null;
  source: "provider" | "estimated";
}

export interface RecordedLlmEvent {
  sessionId: string;
  seq: number;
  eventId: number;
  provider: LlmProvider;
  method: string;
  path: string;
  statusCode: number;
  streaming: boolean;
  model: string | null;
  latencyMs: number;
  ttfbMs: number | null;
  tokens: TokenMetrics;
  payloadBlobHash: string;
  requestBlobHash: string | null;
  responseBlobHash: string | null;
}

export interface LlmProxyOptions {
  host?: string;
  port?: number;
  rootDir?: string;
  recorder?: RecorderDb;
  sessionId?: string;
  sessionName?: string;
  upstreams?: Partial<ProviderUpstreams>;
  onRecorded?: (event: RecordedLlmEvent) => void;
}

export interface RunningLlmProxy {
  url: string;
  host: string;
  port: number;
  sessionId: string;
  recorder: RecorderDb;
  server: http.Server;
  close: () => Promise<void>;
}

export const DEFAULT_PROXY_HOST = "127.0.0.1";
export const DEFAULT_PROXY_PORT = 4141;

export const DEFAULT_UPSTREAMS: ProviderUpstreams = {
  openai: "https://api.openai.com",
  anthropic: "https://api.anthropic.com",
};

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
]);

const REDACTED_HEADERS = new Set([
  "authorization",
  "x-api-key",
  "cookie",
  "set-cookie",
  "proxy-authorization",
]);

export function resolveProviderRoute(
  rawUrl: string,
  upstreams: ProviderUpstreams,
): { provider: LlmProvider; upstreamPath: string; targetUrl: URL } | null {
  let provider: LlmProvider | null = null;
  let rest = "";

  if (rawUrl === "/openai" || rawUrl.startsWith("/openai/") || rawUrl.startsWith("/openai?")) {
    provider = "openai";
    rest = rawUrl.slice("/openai".length);
  } else if (
    rawUrl === "/anthropic" ||
    rawUrl.startsWith("/anthropic/") ||
    rawUrl.startsWith("/anthropic?")
  ) {
    provider = "anthropic";
    rest = rawUrl.slice("/anthropic".length);
  }

  if (!provider) {
    return null;
  }

  const normalizedRest = rest.length === 0 ? "/" : rest.startsWith("?") ? `/${rest}` : rest;
  const base = upstreams[provider].replace(/\/+$/, "");
  const targetUrl = new URL(base + normalizedRest);
  return { provider, upstreamPath: normalizedRest, targetUrl };
}

function buildForwardHeaders(
  incoming: IncomingHttpHeaders,
  targetUrl: URL,
  bodyLength: number,
  method: string,
): Record<string, string | string[]> {
  const out: Record<string, string | string[]> = {};
  for (const [key, value] of Object.entries(incoming)) {
    if (value === undefined) continue;
    const lower = key.toLowerCase();
    if (
      HOP_BY_HOP_HEADERS.has(lower) ||
      lower === "host" ||
      lower === "content-length" ||
      lower.startsWith("x-flightrec-")
    ) {
      continue;
    }
    out[key] = value;
  }
  out.host = targetUrl.host;
  if (bodyLength > 0 || (method !== "GET" && method !== "HEAD")) {
    out["content-length"] = String(bodyLength);
  }
  return out;
}

function singleHeaderValue(raw: string | string[] | undefined): string | null {
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    return trimmed.length > 0 ? trimmed : null;
  }
  if (Array.isArray(raw) && raw.length > 0 && raw[0]) {
    const trimmed = raw[0].trim();
    return trimmed.length > 0 ? trimmed : null;
  }
  return null;
}

function redactHeadersForStorage(
  headers: IncomingHttpHeaders,
): Record<string, string | string[]> {
  const safe: Record<string, string | string[]> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) continue;
    if (REDACTED_HEADERS.has(key.toLowerCase())) {
      safe[key] = "[REDACTED]";
    } else {
      safe[key] = value;
    }
  }
  return safe;
}

function readRequestBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer | string) => {
      chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function decodeIfCompressed(buf: Buffer, contentEncoding: string | undefined): Buffer {
  if (!contentEncoding || buf.byteLength === 0) return buf;
  const enc = contentEncoding.toLowerCase().trim();
  try {
    if (enc === "gzip") return gunzipSync(buf);
    if (enc === "deflate") return inflateSync(buf);
    if (enc === "br") return brotliDecompressSync(buf);
  } catch {
    // Keep raw bytes if upstream sent a malformed or partial compressed body.
  }
  return buf;
}

function estimateTokensFromBytes(byteLength: number): number {
  return byteLength <= 0 ? 0 : Math.ceil(byteLength / 4);
}

function extractRequestModel(requestBuf: Buffer): string | null {
  if (requestBuf.byteLength === 0) return null;
  try {
    const parsed = JSON.parse(requestBuf.toString("utf8")) as { model?: unknown };
    return typeof parsed.model === "string" ? parsed.model : null;
  } catch {
    return null;
  }
}

interface ParsedResponseInfo {
  model: string | null;
  streamedText: string | null;
  tokens: TokenMetrics;
}

function parseNonStreamResponse(
  provider: LlmProvider,
  requestBuf: Buffer,
  responseBuf: Buffer,
): ParsedResponseInfo {
  let model = extractRequestModel(requestBuf);
  let inputTokens: number | null = null;
  let outputTokens: number | null = null;
  let totalTokens: number | null = null;

  try {
    const json = JSON.parse(responseBuf.toString("utf8")) as Record<string, unknown>;
    if (typeof json.model === "string") {
      model = json.model;
    }
    const usage = json.usage as Record<string, unknown> | undefined;
    if (usage && typeof usage === "object") {
      if (provider === "openai") {
        inputTokens = asNum(usage.prompt_tokens) ?? asNum(usage.input_tokens);
        outputTokens = asNum(usage.completion_tokens) ?? asNum(usage.output_tokens);
        totalTokens =
          asNum(usage.total_tokens) ??
          (inputTokens !== null && outputTokens !== null ? inputTokens + outputTokens : null);
      } else {
        inputTokens = asNum(usage.input_tokens);
        outputTokens = asNum(usage.output_tokens);
        totalTokens =
          asNum(usage.total_tokens) ??
          (inputTokens !== null && outputTokens !== null ? inputTokens + outputTokens : null);
      }
    }
  } catch {
    // Non-JSON responses fall back to byte-based token estimation.
  }

  if (inputTokens !== null || outputTokens !== null || totalTokens !== null) {
    return {
      model,
      streamedText: null,
      tokens: {
        inputTokens,
        outputTokens,
        totalTokens:
          totalTokens ??
          (inputTokens !== null && outputTokens !== null ? inputTokens + outputTokens : null),
        source: "provider",
      },
    };
  }

  const estIn = estimateTokensFromBytes(requestBuf.byteLength);
  const estOut = estimateTokensFromBytes(responseBuf.byteLength);
  return {
    model,
    streamedText: null,
    tokens: {
      inputTokens: estIn,
      outputTokens: estOut,
      totalTokens: estIn + estOut,
      source: "estimated",
    },
  };
}

export function parseSseStream(
  provider: LlmProvider,
  requestBuf: Buffer,
  sseText: string,
): ParsedResponseInfo {
  let model = extractRequestModel(requestBuf);
  let inputTokens: number | null = null;
  let outputTokens: number | null = null;
  let totalTokens: number | null = null;
  const textParts: string[] = [];

  for (const rawLine of sseText.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line.startsWith("data:")) continue;
    const payload = line.slice(5).trim();
    if (!payload || payload === "[DONE]") continue;

    let obj: Record<string, unknown>;
    try {
      obj = JSON.parse(payload) as Record<string, unknown>;
    } catch {
      continue;
    }

    if (typeof obj.model === "string") {
      model = obj.model;
    }

    if (provider === "openai") {
      const choices = Array.isArray(obj.choices)
        ? (obj.choices as Array<Record<string, unknown>>)
        : [];
      for (const ch of choices) {
        const delta = ch.delta as Record<string, unknown> | undefined;
        if (delta && typeof delta.content === "string") {
          textParts.push(delta.content);
        }
        if (delta && typeof delta.reasoning_content === "string") {
          textParts.push(delta.reasoning_content);
        }
      }
      // OpenAI Responses API streaming delta format.
      if (obj.type === "response.output_text.delta" && typeof obj.delta === "string") {
        textParts.push(obj.delta);
      }

      const usage =
        (obj.usage as Record<string, unknown> | undefined) ??
        ((obj.response as Record<string, unknown> | undefined)?.usage as
          | Record<string, unknown>
          | undefined);
      if (usage && typeof usage === "object") {
        inputTokens = asNum(usage.prompt_tokens) ?? asNum(usage.input_tokens) ?? inputTokens;
        outputTokens = asNum(usage.completion_tokens) ?? asNum(usage.output_tokens) ?? outputTokens;
        totalTokens = asNum(usage.total_tokens) ?? totalTokens;
      }
    } else {
      const evType = typeof obj.type === "string" ? obj.type : "";
      if (evType === "message_start") {
        const msg = obj.message as Record<string, unknown> | undefined;
        if (msg) {
          if (typeof msg.model === "string") model = msg.model;
          const u = msg.usage as Record<string, unknown> | undefined;
          if (u) {
            inputTokens = asNum(u.input_tokens) ?? inputTokens;
            outputTokens = asNum(u.output_tokens) ?? outputTokens;
          }
        }
      } else if (evType === "content_block_delta") {
        const delta = obj.delta as Record<string, unknown> | undefined;
        if (delta) {
          if (typeof delta.text === "string") textParts.push(delta.text);
          if (typeof delta.thinking === "string") textParts.push(delta.thinking);
        }
      } else if (evType === "message_delta") {
        const u = obj.usage as Record<string, unknown> | undefined;
        if (u) {
          outputTokens = asNum(u.output_tokens) ?? outputTokens;
          inputTokens = asNum(u.input_tokens) ?? inputTokens;
        }
      }
    }
  }

  const streamedText = textParts.join("");
  if (inputTokens !== null || outputTokens !== null || totalTokens !== null) {
    const computedTotal =
      totalTokens ??
      (inputTokens !== null && outputTokens !== null ? inputTokens + outputTokens : null);
    return {
      model,
      streamedText,
      tokens: {
        inputTokens,
        outputTokens,
        totalTokens: computedTotal,
        source: "provider",
      },
    };
  }

  const estIn = estimateTokensFromBytes(requestBuf.byteLength);
  const estOut = estimateTokensFromBytes(
    streamedText.length > 0 ? Buffer.byteLength(streamedText, "utf8") : Buffer.byteLength(sseText, "utf8"),
  );
  return {
    model,
    streamedText,
    tokens: {
      inputTokens: estIn,
      outputTokens: estOut,
      totalTokens: estIn + estOut,
      source: "estimated",
    },
  };
}

function asNum(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function ensureSession(
  recorder: RecorderDb,
  explicitId?: string,
  sessionName?: string,
): string {
  const sessionId = explicitId ?? `sess-${randomUUID()}`;
  const existing = recorder.db
    .prepare("SELECT id FROM sessions WHERE id = ?")
    .get(sessionId) as { id: string } | undefined;

  if (!existing) {
    const meta: Record<string, unknown> = { component: "llm-proxy" };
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
        sessionName?.trim() || "flightrec proxy",
        JSON.stringify(meta),
      );
  }
  return sessionId;
}

export async function startLlmProxy(options: LlmProxyOptions = {}): Promise<RunningLlmProxy> {
  const host = options.host ?? DEFAULT_PROXY_HOST;
  const port = options.port ?? DEFAULT_PROXY_PORT;
  const ownsRecorder = !options.recorder;
  const recorder = options.recorder ?? openRecorderDb(options.rootDir);
  const blobStore = new BlobStore(recorder);
  const sessionId = ensureSession(recorder, options.sessionId, options.sessionName);

  const upstreams: ProviderUpstreams = {
    openai: options.upstreams?.openai ?? DEFAULT_UPSTREAMS.openai,
    anthropic: options.upstreams?.anthropic ?? DEFAULT_UPSTREAMS.anthropic,
  };

  const nextSeqBySession = new Map<string, number>();
  const replayCursorBySession = new Map<string, number>();

  const allocateSeq = (targetSessionId: string): number => {
    let seq = nextSeqBySession.get(targetSessionId);
    if (seq === undefined) {
      const row = recorder.db
        .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM events WHERE session_id = ?")
        .get(targetSessionId) as { max_seq: number } | undefined;
      seq = (row?.max_seq ?? 0) + 1;
    }
    nextSeqBySession.set(targetSessionId, seq + 1);
    return seq;
  };

  const insertEventStmt = recorder.db.prepare(
    `INSERT INTO events (
       session_id, seq, timestamp, event_type, actor, summary, payload_blob_hash, duration_ms
     ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
  );

  const recordExchange = (params: {
    targetSessionId: string;
    provider: LlmProvider;
    method: string;
    upstreamPath: string;
    targetUrl: string;
    statusCode: number;
    streaming: boolean;
    latencyMs: number;
    ttfbMs: number | null;
    requestHeaders: IncomingHttpHeaders;
    responseHeaders: IncomingHttpHeaders;
    requestBody: Buffer;
    rawResponseBody: Buffer;
    error?: string;
  }): RecordedLlmEvent => {
    const contentEncoding =
      typeof params.responseHeaders["content-encoding"] === "string"
        ? params.responseHeaders["content-encoding"]
        : undefined;
    const decodedResponse = decodeIfCompressed(params.rawResponseBody, contentEncoding);

    const parsed = params.error
      ? {
          model: extractRequestModel(params.requestBody),
          streamedText: null,
          tokens: {
            inputTokens: estimateTokensFromBytes(params.requestBody.byteLength),
            outputTokens: 0,
            totalTokens: estimateTokensFromBytes(params.requestBody.byteLength),
            source: "estimated" as const,
          },
        }
      : params.streaming
        ? parseSseStream(params.provider, params.requestBody, decodedResponse.toString("utf8"))
        : parseNonStreamResponse(params.provider, params.requestBody, decodedResponse);

    const reqMime =
      typeof params.requestHeaders["content-type"] === "string"
        ? params.requestHeaders["content-type"]
        : null;
    const resMime =
      typeof params.responseHeaders["content-type"] === "string"
        ? params.responseHeaders["content-type"]
        : null;

    const requestBlobHash =
      params.requestBody.byteLength > 0
        ? blobStore.put(params.requestBody, reqMime).hash
        : null;
    const responseBlobHash =
      decodedResponse.byteLength > 0 ? blobStore.put(decodedResponse, resMime).hash : null;

    const envelope = {
      provider: params.provider,
      method: params.method,
      path: params.upstreamPath,
      targetUrl: params.targetUrl,
      statusCode: params.statusCode,
      streaming: params.streaming,
      model: parsed.model,
      latencyMs: params.latencyMs,
      ttfbMs: params.ttfbMs,
      tokens: parsed.tokens,
      requestHeaders: redactHeadersForStorage(params.requestHeaders),
      responseHeaders: redactHeadersForStorage(params.responseHeaders),
      requestBlobHash,
      responseBlobHash,
      streamedText: parsed.streamedText,
      error: params.error ?? null,
    };

    const envelopeBlob = blobStore.put(JSON.stringify(envelope), "application/json");
    const seq = allocateSeq(params.targetSessionId);

    const eventType = params.error
      ? "llm_error"
      : params.streaming
        ? "llm_stream"
        : "llm_response";
    const tokLabel = `${parsed.tokens.inputTokens ?? "?"}/${parsed.tokens.outputTokens ?? "?"} tok (${parsed.tokens.source})`;
    const modelPart = parsed.model ? `${parsed.model}, ` : "";
    const summary = `${params.method} ${params.upstreamPath} -> ${params.statusCode} (${modelPart}${params.latencyMs}ms, ${tokLabel})`;

    const info = insertEventStmt.run(
      params.targetSessionId,
      seq,
      new Date().toISOString(),
      eventType,
      params.provider,
      summary,
      envelopeBlob.hash,
      params.latencyMs,
    );

    const recorded: RecordedLlmEvent = {
      sessionId: params.targetSessionId,
      seq,
      eventId: Number(info.lastInsertRowid),
      provider: params.provider,
      method: params.method,
      path: params.upstreamPath,
      statusCode: params.statusCode,
      streaming: params.streaming,
      model: parsed.model,
      latencyMs: params.latencyMs,
      ttfbMs: params.ttfbMs,
      tokens: parsed.tokens,
      payloadBlobHash: envelopeBlob.hash,
      requestBlobHash,
      responseBlobHash,
    };

    options.onRecorded?.(recorded);
    return recorded;
  };

  const handleRequest = async (clientReq: IncomingMessage, clientRes: ServerResponse) => {
    const rawUrl = clientReq.url ?? "/";
    const method = (clientReq.method ?? "GET").toUpperCase();

    if (method === "GET" && (rawUrl === "/health" || rawUrl === "/_health")) {
      clientRes.writeHead(200, { "content-type": "application/json; charset=utf-8" });
      clientRes.end(JSON.stringify({ status: "ok", sessionId, upstreams }));
      return;
    }

    const routed = resolveProviderRoute(rawUrl, upstreams);
    if (!routed) {
      clientRes.writeHead(404, { "content-type": "application/json; charset=utf-8" });
      clientRes.end(
        JSON.stringify({
          error: "Unknown route prefix. Use /openai/... or /anthropic/...",
        }),
      );
      return;
    }

    let requestBody: Buffer;
    try {
      requestBody = await readRequestBody(clientReq);
    } catch (err) {
      clientRes.writeHead(400, { "content-type": "application/json; charset=utf-8" });
      clientRes.end(JSON.stringify({ error: `Failed to read request body: ${String(err)}` }));
      return;
    }

    const headerSession = singleHeaderValue(clientReq.headers["x-flightrec-session"]);
    const targetSessionId = headerSession ? ensureSession(recorder, headerSession) : sessionId;
    const flightrecMode = singleHeaderValue(clientReq.headers["x-flightrec-mode"])?.toLowerCase();

    if (flightrecMode === "replay") {
      const lastSeq = replayCursorBySession.get(targetSessionId) ?? 0;
      const match = lookupReplayLlmResponse(recorder, targetSessionId, lastSeq, routed.provider);
      if (match) {
        replayCursorBySession.set(targetSessionId, match.sourceSeq);
        const replayHeaders: Record<string, string> = {
          "content-type": match.contentType,
          "content-length": String(match.body.byteLength),
          "x-flightrec-replayed": "true",
          "x-flightrec-replay-source": match.sourceSessionId,
          "x-flightrec-replay-seq": String(match.sourceSeq),
          "x-flightrec-original-status": String(match.statusCode),
        };
        if (match.streaming) {
          replayHeaders["cache-control"] = "no-cache";
        }
        clientRes.writeHead(200, replayHeaders);
        clientRes.end(match.body);
        return;
      }
    }

    const startTime = performance.now();
    const forwardHeaders = buildForwardHeaders(
      clientReq.headers,
      routed.targetUrl,
      requestBody.byteLength,
      method,
    );
    const transport = routed.targetUrl.protocol === "https:" ? https : http;

    let recordedAlready = false;
    const upstreamReq = transport.request(
      routed.targetUrl,
      {
        method,
        headers: forwardHeaders,
      },
      (upstreamRes) => {
        const ttfbMs = Math.max(0, Math.round(performance.now() - startTime));
        const statusCode = upstreamRes.statusCode ?? 502;
        const contentType = String(upstreamRes.headers["content-type"] ?? "");
        const isSse = contentType.toLowerCase().includes("text/event-stream");

        const clientHeaders: Record<string, string | string[]> = {};
        for (const [key, value] of Object.entries(upstreamRes.headers)) {
          if (value === undefined) continue;
          if (HOP_BY_HOP_HEADERS.has(key.toLowerCase())) continue;
          clientHeaders[key] = value;
        }
        if (isSse) {
          clientHeaders["cache-control"] = clientHeaders["cache-control"] ?? "no-cache";
          clientHeaders["x-accel-buffering"] = "no";
        }

        clientRes.writeHead(statusCode, clientHeaders);
        if (isSse) {
          clientRes.flushHeaders();
        }

        const chunks: Buffer[] = [];
        const finalize = (error?: string) => {
          if (recordedAlready) return;
          recordedAlready = true;
          const latencyMs = Math.max(0, Math.round(performance.now() - startTime));
          recordExchange({
            targetSessionId,
            provider: routed.provider,
            method,
            upstreamPath: routed.upstreamPath,
            targetUrl: routed.targetUrl.toString(),
            statusCode,
            streaming: isSse,
            latencyMs,
            ttfbMs,
            requestHeaders: clientReq.headers,
            responseHeaders: upstreamRes.headers,
            requestBody,
            rawResponseBody: Buffer.concat(chunks),
            error,
          });
        };

        // Pipe every chunk straight to the client without buffering delay while retaining a copy in memory.
        upstreamRes.on("data", (chunk: Buffer | string) => {
          const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
          chunks.push(buf);
          if (!clientRes.writableEnded) {
            const ok = clientRes.write(buf);
            if (!ok) {
              upstreamRes.pause();
              clientRes.once("drain", () => upstreamRes.resume());
            }
          }
        });

        upstreamRes.on("end", () => {
          if (!clientRes.writableEnded) {
            clientRes.end();
          }
          finalize();
        });

        upstreamRes.on("error", (err) => {
          if (!clientRes.writableEnded) {
            clientRes.end();
          }
          finalize(`Upstream stream error: ${err.message}`);
        });

        clientRes.on("close", () => {
          if (!upstreamRes.complete) {
            upstreamRes.destroy();
            finalize("Client closed connection before stream completed");
          }
        });
      },
    );

    upstreamReq.on("error", (err) => {
      const latencyMs = Math.max(0, Math.round(performance.now() - startTime));
      if (!recordedAlready) {
        recordedAlready = true;
        recordExchange({
          targetSessionId,
          provider: routed.provider,
          method,
          upstreamPath: routed.upstreamPath,
          targetUrl: routed.targetUrl.toString(),
          statusCode: 502,
          streaming: false,
          latencyMs,
          ttfbMs: null,
          requestHeaders: clientReq.headers,
          responseHeaders: {},
          requestBody,
          rawResponseBody: Buffer.alloc(0),
          error: `Upstream request failed: ${err.message}`,
        });
      }
      if (!clientRes.headersSent) {
        clientRes.writeHead(502, { "content-type": "application/json; charset=utf-8" });
      }
      if (!clientRes.writableEnded) {
        clientRes.end(JSON.stringify({ error: `Upstream request failed: ${err.message}` }));
      }
    });

    if (requestBody.byteLength > 0) {
      upstreamReq.write(requestBody);
    }
    upstreamReq.end();
  };

  const server = http.createServer((req, res) => {
    void handleRequest(req, res);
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
    if (recorder.db.open) {
      recorder.db
        .prepare("UPDATE sessions SET ended_at = ?, status = 'completed' WHERE id = ?")
        .run(new Date().toISOString(), sessionId);
    }
    if (ownsRecorder) {
      recorder.close();
    }
  };

  return {
    url,
    host,
    port: bound.port,
    sessionId,
    recorder,
    server,
    close,
  };
}
