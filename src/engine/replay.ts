import { randomUUID } from "node:crypto";
import { BlobStore } from "../storage/blobs.js";
import type { EventRow, FileSnapshotRow, RecorderDb, SessionRow } from "../storage/db.js";

export interface ForkedSessionSummary {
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

export interface ForkResultDto {
  session: ForkedSessionSummary;
  new_session_id: string;
  forkedFromSessionId: string;
  forkedAtSeq: number;
  copiedEvents: number;
  copiedSnapshots: number;
}

export interface ReplayMatch {
  sourceSessionId: string;
  sourceSeq: number;
  eventType: string;
  statusCode: number;
  contentType: string;
  streaming: boolean;
  body: Buffer;
}

function parseJsonObject(raw: string | null): Record<string, unknown> | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

function readEnvelope(blobStore: BlobStore, hash: string | null): Record<string, unknown> | null {
  if (!hash) return null;
  try {
    const meta = blobStore.getMeta(hash);
    if (!meta || meta.sizeBytes > 2 * 1024 * 1024) return null;
    const buf = blobStore.get(hash);
    if (!buf) return null;
    return parseJsonObject(buf.toString("utf8"));
  } catch {
    return null;
  }
}

function extractTokenTotal(env: Record<string, unknown> | null): number {
  const tokens = env?.tokens as Record<string, unknown> | undefined;
  if (!tokens || typeof tokens !== "object") return 0;
  if (typeof tokens.totalTokens === "number") return tokens.totalTokens;
  const input = typeof tokens.inputTokens === "number" ? tokens.inputTokens : 0;
  const output = typeof tokens.outputTokens === "number" ? tokens.outputTokens : 0;
  return input + output;
}

function buildSessionSummary(recorder: RecorderDb, row: SessionRow): ForkedSessionSummary {
  const blobStore = new BlobStore(recorder);
  const events = recorder.db
    .prepare("SELECT payload_blob_hash, duration_ms FROM events WHERE session_id = ?")
    .all(row.id) as Array<{ payload_blob_hash: string | null; duration_ms: number | null }>;
  const snapCount = (
    recorder.db
      .prepare("SELECT COUNT(*) AS n FROM file_snapshots WHERE session_id = ?")
      .get(row.id) as { n: number }
  ).n;

  let totalTokens = 0;
  let totalLatencyMs = 0;
  for (const ev of events) {
    if (typeof ev.duration_ms === "number") totalLatencyMs += ev.duration_ms;
    totalTokens += extractTokenTotal(readEnvelope(blobStore, ev.payload_blob_hash));
  }

  return {
    id: row.id,
    startedAt: row.started_at,
    endedAt: row.ended_at,
    cwd: row.cwd,
    command: row.command,
    status: row.status,
    metadata: parseJsonObject(row.metadata_json),
    eventCount: events.length,
    snapshotCount: snapCount,
    totalTokens,
    totalLatencyMs,
  };
}

/** Fork an existing session at targetSeq, copying events and remapped file_snapshots in one transaction. */
export function forkSessionAtSeq(
  recorder: RecorderDb,
  sourceSessionId: string,
  targetSeq: number,
  label?: string,
): ForkResultDto {
  if (!Number.isInteger(targetSeq) || targetSeq < 0) {
    throw new Error("seq must be a non-negative integer");
  }

  const source = recorder.db
    .prepare(
      `SELECT id, started_at, ended_at, cwd, command, status, metadata_json
       FROM sessions
       WHERE id = ?`,
    )
    .get(sourceSessionId) as SessionRow | undefined;

  if (!source) {
    throw new Error(`Session "${sourceSessionId}" not found`);
  }

  const eventsToCopy = recorder.db
    .prepare(
      `SELECT id, session_id, seq, timestamp, event_type, actor, summary, payload_blob_hash, duration_ms
       FROM events
       WHERE session_id = ? AND seq <= ?
       ORDER BY seq ASC, id ASC`,
    )
    .all(sourceSessionId, targetSeq) as EventRow[];

  if (eventsToCopy.length === 0) {
    throw new Error(`No events found at or before seq ${targetSeq} in session "${sourceSessionId}"`);
  }

  const snapshotsToCopy = recorder.db
    .prepare(
      `SELECT id, session_id, seq, event_id, file_path, operation, before_blob_hash, after_blob_hash, created_at
       FROM file_snapshots
       WHERE session_id = ? AND seq <= ?
       ORDER BY seq ASC, id ASC`,
    )
    .all(sourceSessionId, targetSeq) as FileSnapshotRow[];

  const newSessionId = `fork-${randomUUID().slice(0, 8)}`;
  const now = new Date().toISOString();
  const baseMeta = parseJsonObject(source.metadata_json) ?? {};
  const newMeta = {
    ...baseMeta,
    forkedFromSessionId: source.id,
    forkedAtSeq: targetSeq,
    forkedAt: now,
    label: label?.trim() || `Fork of ${source.id} at #${targetSeq}`,
  };

  const runFork = recorder.db.transaction(() => {
    recorder.db
      .prepare(
        `INSERT INTO sessions (id, started_at, ended_at, cwd, command, status, metadata_json)
         VALUES (?, ?, NULL, ?, ?, 'running', ?)`,
      )
      .run(newSessionId, now, source.cwd, source.command, JSON.stringify(newMeta));

    const insertEv = recorder.db.prepare(
      `INSERT INTO events (
         session_id, seq, timestamp, event_type, actor, summary, payload_blob_hash, duration_ms
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    );

    const oldToNewEventId = new Map<number, number>();
    for (const ev of eventsToCopy) {
      const info = insertEv.run(
        newSessionId,
        ev.seq,
        ev.timestamp,
        ev.event_type,
        ev.actor,
        ev.summary,
        ev.payload_blob_hash,
        ev.duration_ms,
      );
      oldToNewEventId.set(ev.id, Number(info.lastInsertRowid));
    }

    const insertSnap = recorder.db.prepare(
      `INSERT INTO file_snapshots (
         session_id, seq, event_id, file_path, operation, before_blob_hash, after_blob_hash, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    );

    for (const snap of snapshotsToCopy) {
      const mappedEventId =
        snap.event_id !== null ? (oldToNewEventId.get(snap.event_id) ?? null) : null;
      insertSnap.run(
        newSessionId,
        snap.seq,
        mappedEventId,
        snap.file_path,
        snap.operation,
        snap.before_blob_hash,
        snap.after_blob_hash,
        snap.created_at,
      );
    }
  });

  runFork();

  const createdRow = recorder.db
    .prepare(
      `SELECT id, started_at, ended_at, cwd, command, status, metadata_json
       FROM sessions
       WHERE id = ?`,
    )
    .get(newSessionId) as SessionRow | undefined;

  if (!createdRow) {
    throw new Error("Forked session could not be read back from SQLite");
  }

  const created = buildSessionSummary(recorder, createdRow);
  return {
    session: created,
    new_session_id: created.id,
    forkedFromSessionId: source.id,
    forkedAtSeq: targetSeq,
    copiedEvents: eventsToCopy.length,
    copiedSnapshots: snapshotsToCopy.length,
  };
}

/**
 * Look up the next recorded LLM response for replay mode.
 * For forked sessions, replays recorded LLM events from the parent session up to forkedAtSeq;
 * for non-forked sessions, replays from the session's own recorded LLM events.
 */
export function lookupReplayLlmResponse(
  recorder: RecorderDb,
  sessionId: string,
  afterSeq: number,
  provider?: string,
): ReplayMatch | null {
  const sessionRow = recorder.db
    .prepare("SELECT id, metadata_json FROM sessions WHERE id = ?")
    .get(sessionId) as { id: string; metadata_json: string | null } | undefined;

  if (!sessionRow) return null;

  const meta = parseJsonObject(sessionRow.metadata_json);
  const sourceSessionId =
    typeof meta?.forkedFromSessionId === "string" ? meta.forkedFromSessionId : sessionRow.id;
  const maxSeq =
    typeof meta?.forkedAtSeq === "number" && Number.isInteger(meta.forkedAtSeq)
      ? meta.forkedAtSeq
      : null;

  const candidates = (
    maxSeq !== null
      ? recorder.db
          .prepare(
            `SELECT id, session_id, seq, event_type, actor, payload_blob_hash
             FROM events
             WHERE session_id = ?
               AND seq > ?
               AND seq <= ?
               AND event_type IN ('llm_response', 'llm_stream')
             ORDER BY seq ASC, id ASC`,
          )
          .all(sourceSessionId, afterSeq, maxSeq)
      : recorder.db
          .prepare(
            `SELECT id, session_id, seq, event_type, actor, payload_blob_hash
             FROM events
             WHERE session_id = ?
               AND seq > ?
               AND event_type IN ('llm_response', 'llm_stream')
             ORDER BY seq ASC, id ASC`,
          )
          .all(sourceSessionId, afterSeq)
  ) as Array<{
    id: number;
    session_id: string;
    seq: number;
    event_type: string;
    actor: string | null;
    payload_blob_hash: string | null;
  }>;

  const blobStore = new BlobStore(recorder);
  for (const row of candidates) {
    if (provider && row.actor && row.actor !== provider) continue;
    const env = readEnvelope(blobStore, row.payload_blob_hash);
    if (!env) continue;
    const responseHash = typeof env.responseBlobHash === "string" ? env.responseBlobHash : null;
    if (!responseHash) continue;

    const blobMeta = blobStore.getMeta(responseHash);
    const body = blobStore.get(responseHash);
    if (!body) continue;

    const streaming = env.streaming === true || row.event_type === "llm_stream";
    const respHeaders = env.responseHeaders as Record<string, unknown> | undefined;
    const headerCt =
      respHeaders && typeof respHeaders["content-type"] === "string"
        ? respHeaders["content-type"]
        : null;
    const contentType =
      headerCt ??
      blobMeta?.mimeType ??
      (streaming ? "text/event-stream; charset=utf-8" : "application/json; charset=utf-8");

    return {
      sourceSessionId,
      sourceSeq: row.seq,
      eventType: row.event_type,
      statusCode: typeof env.statusCode === "number" ? env.statusCode : 200,
      contentType,
      streaming,
      body,
    };
  }

  return null;
}
