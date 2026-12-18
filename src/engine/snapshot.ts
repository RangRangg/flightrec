import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { BlobStore, computeBlobHash } from "../storage/blobs.js";
import type { FileSnapshotOp, RecorderDb } from "../storage/db.js";

export const DEFAULT_IGNORE_DIRS = new Set(["node_modules", ".git", ".flightrec", "dist"]);
export const DEFAULT_MAX_FILE_BYTES = 10 * 1024 * 1024;

export interface SnapshotOptions {
  rootDir?: string;
  ignoreDirs?: Iterable<string>;
  maxFileBytes?: number;
}

export interface WorkspaceFileHash {
  relPath: string;
  absPath: string;
  hash: string;
  sizeBytes: number;
  mtimeMs: number;
}

export interface FileDiffEntry {
  filePath: string;
  operation: FileSnapshotOp;
  beforeHash: string | null;
  afterHash: string | null;
}

export interface RecordedFileSnapshot {
  id: number;
  sessionId: string;
  seq: number;
  eventId: number | null;
  filePath: string;
  operation: FileSnapshotOp;
  beforeBlobHash: string | null;
  afterBlobHash: string | null;
  createdAt: string;
}

export function hashWorkspaceFiles(
  rootDir: string,
  options: Omit<SnapshotOptions, "rootDir"> = {},
): Map<string, WorkspaceFileHash> {
  const absRoot = path.resolve(rootDir);
  const ignored = new Set(DEFAULT_IGNORE_DIRS);
  if (options.ignoreDirs) {
    for (const dir of options.ignoreDirs) ignored.add(dir);
  }
  const maxFileBytes = options.maxFileBytes ?? DEFAULT_MAX_FILE_BYTES;
  const results = new Map<string, WorkspaceFileHash>();

  const walk = (dir: string): void => {
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    entries.sort((a, b) => a.name.localeCompare(b.name));

    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        if (ignored.has(entry.name)) continue;
        walk(full);
      } else if (entry.isFile()) {
        try {
          const st = statSync(full);
          if (st.size > maxFileBytes) continue;
          const content = readFileSync(full);
          const relPath = path.relative(absRoot, full).replace(/\\/g, "/");
          results.set(relPath, {
            relPath,
            absPath: full,
            hash: computeBlobHash(content),
            sizeBytes: st.size,
            mtimeMs: st.mtimeMs,
          });
        } catch {
          // Skip files that disappear or cannot be read mid-scan.
        }
      }
    }
  };

  walk(absRoot);
  return results;
}

export function diffWorkspaceHashes(
  previous: Map<string, WorkspaceFileHash>,
  current: Map<string, WorkspaceFileHash>,
): FileDiffEntry[] {
  const diffs: FileDiffEntry[] = [];

  for (const [relPath, cur] of current) {
    const prev = previous.get(relPath);
    if (!prev) {
      diffs.push({
        filePath: relPath,
        operation: "create",
        beforeHash: null,
        afterHash: cur.hash,
      });
    } else if (prev.hash !== cur.hash) {
      diffs.push({
        filePath: relPath,
        operation: "modify",
        beforeHash: prev.hash,
        afterHash: cur.hash,
      });
    }
  }

  for (const [relPath, prev] of previous) {
    if (!current.has(relPath)) {
      diffs.push({
        filePath: relPath,
        operation: "delete",
        beforeHash: prev.hash,
        afterHash: null,
      });
    }
  }

  diffs.sort((a, b) => a.filePath.localeCompare(b.filePath));
  return diffs;
}

export class SnapshotEngine {
  private readonly rootDir: string;
  private readonly ignoreDirs: Set<string>;
  private readonly maxFileBytes: number;
  private readonly blobStore: BlobStore;
  private baseline = new Map<string, WorkspaceFileHash>();

  constructor(
    private readonly recorder: RecorderDb,
    options: SnapshotOptions = {},
  ) {
    this.rootDir = path.resolve(options.rootDir ?? recorder.rootDir);
    this.ignoreDirs = new Set(DEFAULT_IGNORE_DIRS);
    if (options.ignoreDirs) {
      for (const dir of options.ignoreDirs) this.ignoreDirs.add(dir);
    }
    this.maxFileBytes = options.maxFileBytes ?? DEFAULT_MAX_FILE_BYTES;
    this.blobStore = new BlobStore(recorder);
  }

  /** Scan workspace and seed content-addressable blobs so future modify/delete snapshots keep valid before_blob_hash references. */
  captureBaseline(): Map<string, WorkspaceFileHash> {
    const scanned = hashWorkspaceFiles(this.rootDir, {
      ignoreDirs: this.ignoreDirs,
      maxFileBytes: this.maxFileBytes,
    });

    const seed = this.recorder.db.transaction(() => {
      for (const entry of scanned.values()) {
        if (!this.blobStore.has(entry.hash)) {
          try {
            const buf = readFileSync(entry.absPath);
            this.blobStore.put(buf);
          } catch {
            // Skip files removed between hash and blob read.
          }
        }
      }
    });
    seed();

    this.baseline = scanned;
    return new Map(scanned);
  }

  /** Detect changed files since the last baseline/capture, persist blobs + file_snapshots, and advance baseline. */
  captureChanges(
    sessionId: string,
    seq: number,
    eventId: number | null = null,
  ): RecordedFileSnapshot[] {
    const current = hashWorkspaceFiles(this.rootDir, {
      ignoreDirs: this.ignoreDirs,
      maxFileBytes: this.maxFileBytes,
    });
    const diffs = diffWorkspaceHashes(this.baseline, current);
    if (diffs.length === 0) {
      return [];
    }

    const insertStmt = this.recorder.db.prepare(
      `INSERT INTO file_snapshots (
         session_id, seq, event_id, file_path, operation, before_blob_hash, after_blob_hash, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    );

    const createdAt = new Date().toISOString();
    const recorded: RecordedFileSnapshot[] = [];

    const persist = this.recorder.db.transaction(() => {
      for (const diff of diffs) {
        let afterHash = diff.afterHash;
        if (afterHash) {
          const entry = current.get(diff.filePath);
          if (entry) {
            try {
              const stored = this.blobStore.put(readFileSync(entry.absPath));
              afterHash = stored.hash;
              entry.hash = stored.hash;
            } catch {
              continue;
            }
          }
        }

        const beforeHash =
          diff.beforeHash && this.blobStore.has(diff.beforeHash) ? diff.beforeHash : null;

        const info = insertStmt.run(
          sessionId,
          seq,
          eventId,
          diff.filePath,
          diff.operation,
          beforeHash,
          afterHash,
          createdAt,
        );

        recorded.push({
          id: Number(info.lastInsertRowid),
          sessionId,
          seq,
          eventId,
          filePath: diff.filePath,
          operation: diff.operation,
          beforeBlobHash: beforeHash,
          afterBlobHash: afterHash,
          createdAt,
        });
      }
    });

    persist();
    this.baseline = current;
    return recorded;
  }

  getBaseline(): Map<string, WorkspaceFileHash> {
    return new Map(this.baseline);
  }
}
