import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  BLOBS_DIRNAME,
  FLIGHTREC_DIR,
  type BlobRow,
  type BlobStorageKind,
  type RecorderDb,
} from "./db.js";

export const INLINE_BLOB_THRESHOLD_BYTES = 16 * 1024;

export type BlobInput = Buffer | Uint8Array | string;

export interface StoredBlob {
  hash: string;
  sizeBytes: number;
  storageKind: BlobStorageKind;
  filePath: string | null;
  mimeType: string | null;
  createdAt: string;
  deduplicated: boolean;
}

export interface BlobMeta {
  hash: string;
  sizeBytes: number;
  storageKind: BlobStorageKind;
  filePath: string | null;
  mimeType: string | null;
  createdAt: string;
}

const SHA256_HEX_RE = /^[a-f0-9]{64}$/;

export function toBuffer(input: BlobInput): Buffer {
  if (typeof input === "string") {
    return Buffer.from(input, "utf8");
  }
  return Buffer.isBuffer(input) ? input : Buffer.from(input);
}

export function computeBlobHash(data: BlobInput): string {
  return createHash("sha256").update(toBuffer(data)).digest("hex");
}

function writeFileAtomic(destPath: string, data: Buffer): void {
  const dir = path.dirname(destPath);
  mkdirSync(dir, { recursive: true });
  const tmpPath = path.join(dir, `.tmp-${process.pid}-${randomBytes(6).toString("hex")}`);
  try {
    writeFileSync(tmpPath, data);
    renameSync(tmpPath, destPath);
  } catch (err) {
    if (existsSync(tmpPath)) {
      try {
        unlinkSync(tmpPath);
      } catch {
        // Best-effort cleanup if temp rename failed.
      }
    }
    throw err;
  }
}

export function putBlob(
  recorder: RecorderDb,
  input: BlobInput,
  mimeType: string | null = null,
): StoredBlob {
  const data = toBuffer(input);
  const hash = computeBlobHash(data);
  const sizeBytes = data.byteLength;

  const existing = recorder.db
    .prepare(
      `SELECT hash, size_bytes, storage_kind, file_path, mime_type, created_at
       FROM blobs
       WHERE hash = ?`,
    )
    .get(hash) as Omit<BlobRow, "inline_data"> | undefined;

  if (existing) {
    // Re-materialize missing external file if a deduplicated file blob was removed from disk.
    if (existing.storage_kind === "file") {
      const absPath = path.join(recorder.blobsDir, hash);
      if (!existsSync(absPath)) {
        writeFileAtomic(absPath, data);
      }
    }
    return {
      hash: existing.hash,
      sizeBytes: existing.size_bytes,
      storageKind: existing.storage_kind,
      filePath: existing.file_path,
      mimeType: existing.mime_type,
      createdAt: existing.created_at,
      deduplicated: true,
    };
  }

  const createdAt = new Date().toISOString();
  const isInline = sizeBytes < INLINE_BLOB_THRESHOLD_BYTES;
  const storageKind: BlobStorageKind = isInline ? "inline" : "file";
  const relativePath = isInline ? null : `${FLIGHTREC_DIR}/${BLOBS_DIRNAME}/${hash}`;

  if (!isInline) {
    const absPath = path.join(recorder.blobsDir, hash);
    if (!existsSync(absPath)) {
      writeFileAtomic(absPath, data);
    }
  }

  recorder.db
    .prepare(
      `INSERT OR IGNORE INTO blobs (
         hash, size_bytes, storage_kind, inline_data, file_path, mime_type, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(hash, sizeBytes, storageKind, isInline ? data : null, relativePath, mimeType, createdAt);

  return {
    hash,
    sizeBytes,
    storageKind,
    filePath: relativePath,
    mimeType,
    createdAt,
    deduplicated: false,
  };
}

export function getBlob(recorder: RecorderDb, hash: string): Buffer | null {
  if (!SHA256_HEX_RE.test(hash)) {
    throw new Error(`Invalid SHA-256 blob hash: ${hash}`);
  }

  const row = recorder.db
    .prepare(
      `SELECT hash, size_bytes, storage_kind, inline_data, file_path
       FROM blobs
       WHERE hash = ?`,
    )
    .get(hash) as Pick<BlobRow, "hash" | "size_bytes" | "storage_kind" | "inline_data" | "file_path"> | undefined;

  if (!row) {
    return null;
  }

  let data: Buffer;
  if (row.storage_kind === "inline") {
    if (!row.inline_data) {
      throw new Error(`Blob ${hash} is marked inline but inline_data is null`);
    }
    data = Buffer.from(row.inline_data);
  } else {
    const absPath = path.join(recorder.blobsDir, hash);
    if (!existsSync(absPath)) {
      throw new Error(`Blob file missing on disk for hash ${hash}: ${absPath}`);
    }
    data = readFileSync(absPath);
  }

  const actualHash = computeBlobHash(data);
  if (actualHash !== hash) {
    throw new Error(`Blob integrity mismatch for ${hash} (got ${actualHash})`);
  }

  return data;
}

export function getBlobMeta(recorder: RecorderDb, hash: string): BlobMeta | null {
  if (!SHA256_HEX_RE.test(hash)) {
    return null;
  }
  const row = recorder.db
    .prepare(
      `SELECT hash, size_bytes, storage_kind, file_path, mime_type, created_at
       FROM blobs
       WHERE hash = ?`,
    )
    .get(hash) as Omit<BlobRow, "inline_data"> | undefined;

  if (!row) return null;
  return {
    hash: row.hash,
    sizeBytes: row.size_bytes,
    storageKind: row.storage_kind,
    filePath: row.file_path,
    mimeType: row.mime_type,
    createdAt: row.created_at,
  };
}

export function hasBlob(recorder: RecorderDb, hash: string): boolean {
  return getBlobMeta(recorder, hash) !== null;
}

export class BlobStore {
  constructor(private readonly recorder: RecorderDb) {}

  put(input: BlobInput, mimeType: string | null = null): StoredBlob {
    return putBlob(this.recorder, input, mimeType);
  }

  get(hash: string): Buffer | null {
    return getBlob(this.recorder, hash);
  }

  getMeta(hash: string): BlobMeta | null {
    return getBlobMeta(this.recorder, hash);
  }

  has(hash: string): boolean {
    return hasBlob(this.recorder, hash);
  }
}
