import { mkdirSync } from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";

export const FLIGHTREC_DIR = ".flightrec";
export const RECORDER_DB_FILENAME = "recorder.db";
export const BLOBS_DIRNAME = "blobs";

export type SessionStatus = "running" | "completed" | "failed";
export type BlobStorageKind = "inline" | "file";
export type FileSnapshotOp = "create" | "modify" | "delete";

export interface SessionRow {
  id: string;
  started_at: string;
  ended_at: string | null;
  cwd: string;
  command: string | null;
  status: SessionStatus;
  metadata_json: string | null;
}

export interface BlobRow {
  hash: string;
  size_bytes: number;
  storage_kind: BlobStorageKind;
  inline_data: Buffer | null;
  file_path: string | null;
  mime_type: string | null;
  created_at: string;
}

export interface EventRow {
  id: number;
  session_id: string;
  seq: number;
  timestamp: string;
  event_type: string;
  actor: string | null;
  summary: string | null;
  payload_blob_hash: string | null;
  duration_ms: number | null;
}

export interface FileSnapshotRow {
  id: number;
  session_id: string;
  seq: number;
  event_id: number | null;
  file_path: string;
  operation: FileSnapshotOp;
  before_blob_hash: string | null;
  after_blob_hash: string | null;
  created_at: string;
}

export interface RecorderDb {
  db: Database.Database;
  rootDir: string;
  flightrecDir: string;
  dbPath: string;
  blobsDir: string;
  close: () => void;
}

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  started_at TEXT NOT NULL,
  ended_at TEXT,
  cwd TEXT NOT NULL,
  command TEXT,
  status TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'completed', 'failed')),
  metadata_json TEXT
);

CREATE TABLE IF NOT EXISTS blobs (
  hash TEXT PRIMARY KEY,
  size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
  storage_kind TEXT NOT NULL CHECK (storage_kind IN ('inline', 'file')),
  inline_data BLOB,
  file_path TEXT,
  mime_type TEXT,
  created_at TEXT NOT NULL,
  CHECK (
    (storage_kind = 'inline' AND inline_data IS NOT NULL AND file_path IS NULL) OR
    (storage_kind = 'file' AND inline_data IS NULL AND file_path IS NOT NULL)
  )
);

CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  seq INTEGER NOT NULL CHECK (seq >= 0),
  timestamp TEXT NOT NULL,
  event_type TEXT NOT NULL,
  actor TEXT,
  summary TEXT,
  payload_blob_hash TEXT REFERENCES blobs(hash),
  duration_ms INTEGER,
  UNIQUE (session_id, seq)
);

CREATE TABLE IF NOT EXISTS file_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  seq INTEGER NOT NULL CHECK (seq >= 0),
  event_id INTEGER REFERENCES events(id) ON DELETE SET NULL,
  file_path TEXT NOT NULL,
  operation TEXT NOT NULL CHECK (operation IN ('create', 'modify', 'delete')),
  before_blob_hash TEXT REFERENCES blobs(hash),
  after_blob_hash TEXT REFERENCES blobs(hash),
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_session_seq
  ON events (session_id, seq);

CREATE INDEX IF NOT EXISTS idx_file_snapshots_session_seq
  ON file_snapshots (session_id, seq);

CREATE INDEX IF NOT EXISTS idx_file_snapshots_session_path
  ON file_snapshots (session_id, file_path);
`;

export function resolveRecorderPaths(rootDir: string = process.cwd()): {
  rootDir: string;
  flightrecDir: string;
  dbPath: string;
  blobsDir: string;
} {
  const absRoot = path.resolve(rootDir);
  const flightrecDir = path.join(absRoot, FLIGHTREC_DIR);
  const dbPath = path.join(flightrecDir, RECORDER_DB_FILENAME);
  const blobsDir = path.join(flightrecDir, BLOBS_DIRNAME);
  return { rootDir: absRoot, flightrecDir, dbPath, blobsDir };
}

export function initSchema(db: Database.Database): void {
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA foreign_keys = ON;
  `);
  db.exec(SCHEMA_SQL);
}

export function openRecorderDb(rootDir: string = process.cwd()): RecorderDb {
  const paths = resolveRecorderPaths(rootDir);
  mkdirSync(paths.flightrecDir, { recursive: true });
  mkdirSync(paths.blobsDir, { recursive: true });

  const db = new Database(paths.dbPath);
  initSchema(db);

  return {
    db,
    ...paths,
    close: () => {
      if (db.open) {
        db.close();
      }
    },
  };
}
