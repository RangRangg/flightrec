import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { hashWorkspaceFiles } from "../dist/engine/snapshot.js";
import { startLlmProxy } from "../dist/proxy/llm-proxy.js";
import { startApiServer } from "../dist/server/api.js";
import { BlobStore, INLINE_BLOB_THRESHOLD_BYTES } from "../dist/storage/blobs.js";
import { openRecorderDb } from "../dist/storage/db.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CLI_PATH = path.resolve(__dirname, "../dist/cli.js");

function makeTempDir(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

test("Stage 1: SQLite WAL mode, foreign keys, and CAS inline vs file blobs", () => {
  const dir = makeTempDir("flightrec-t1-");
  const recorder = openRecorderDb(dir);
  try {
    assert.equal(String(recorder.db.pragma("journal_mode", { simple: true })).toLowerCase(), "wal");
    assert.equal(recorder.db.pragma("foreign_keys", { simple: true }), 1);

    const store = new BlobStore(recorder);
    const small = Buffer.alloc(INLINE_BLOB_THRESHOLD_BYTES - 1, 0x61);
    const smallPut = store.put(small, "text/plain");
    assert.equal(smallPut.storageKind, "inline");
    assert.equal(smallPut.deduplicated, false);

    const smallDup = store.put(small, "text/plain");
    assert.equal(smallDup.deduplicated, true);
    assert.equal(smallDup.hash, smallPut.hash);

    const large = Buffer.alloc(INLINE_BLOB_THRESHOLD_BYTES, 0x62);
    const largePut = store.put(large, "application/octet-stream");
    assert.equal(largePut.storageKind, "file");
    assert.ok(fs.existsSync(path.join(recorder.blobsDir, largePut.hash)));

    assert.deepEqual(store.get(smallPut.hash), small);
    assert.deepEqual(store.get(largePut.hash), large);

    assert.throws(() => {
      recorder.db
        .prepare(
          `INSERT INTO events (session_id, seq, timestamp, event_type)
           VALUES ('missing-session', 1, ?, 'test')`,
        )
        .run(new Date().toISOString());
    });
  } finally {
    recorder.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("Stage 2 & Replay: LLM proxy JSON, SSE streaming, secret redaction, fork, and replay mode", async () => {
  const dir = makeTempDir("flightrec-t2-");
  let upstreamHits = 0;
  let lastHeaders = {};

  const upstream = http.createServer(async (req, res) => {
    upstreamHits += 1;
    lastHeaders = { ...req.headers };
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));

    if (body.stream) {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8" });
      res.write(
        `data: ${JSON.stringify({ model: "gpt-4o-mini", choices: [{ delta: { content: "hello " } }] })}\n\n`,
      );
      await new Promise((r) => setTimeout(r, 20));
      res.write(
        `data: ${JSON.stringify({ model: "gpt-4o-mini", choices: [{ delta: { content: "world" } }], usage: { prompt_tokens: 12, completion_tokens: 4, total_tokens: 16 } })}\n\n`,
      );
      res.write("data: [DONE]\n\n");
      res.end();
      return;
    }

    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(
      JSON.stringify({
        id: `hit-${upstreamHits}`,
        model: "gpt-4o-mini",
        choices: [{ message: { role: "assistant", content: "ok" } }],
        usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
      }),
    );
  });

  await new Promise((r) => upstream.listen(0, "127.0.0.1", r));
  const upBase = `http://127.0.0.1:${upstream.address().port}`;
  const proxy = await startLlmProxy({
    host: "127.0.0.1",
    port: 0,
    rootDir: dir,
    sessionId: "sess-llm",
    upstreams: { openai: upBase, anthropic: upBase },
  });
  const api = await startApiServer({ host: "127.0.0.1", port: 0, recorder: proxy.recorder });

  try {
    const r1 = await fetch(`${proxy.url}/openai/v1/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: "Bearer sk-unit-secret" },
      body: JSON.stringify({ model: "gpt-4o-mini", messages: [{ role: "user", content: "hi" }] }),
    });
    assert.equal(r1.status, 200);
    assert.equal((await r1.json()).id, "hit-1");

    const r2 = await fetch(`${proxy.url}/openai/v1/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: "Bearer sk-unit-secret" },
      body: JSON.stringify({
        model: "gpt-4o-mini",
        stream: true,
        messages: [{ role: "user", content: "stream" }],
      }),
    });
    assert.equal(r2.status, 200);
    const sseBody = await r2.text();
    assert.ok(sseBody.includes("hello "));
    assert.equal(upstreamHits, 2);

    // Verify secret header was redacted in stored envelope blob
    const evs = await (await fetch(`${api.url}/api/sessions/sess-llm/events`)).json();
    assert.equal(evs.events.length, 2);
    const envBlob = await (await fetch(`${api.url}/api/blobs/${evs.events[0].payloadBlobHash}`)).json();
    assert.equal(envBlob.json.requestHeaders.authorization, "[REDACTED]");

    // Cross-origin request must be rejected with 403
    const evil = await fetch(`${api.url}/api/sessions`, { headers: { origin: "https://evil.example" } });
    assert.equal(evil.status, 403);

    // Fork at seq 2 and replay both recorded responses without hitting upstream
    const forkRes = await fetch(`${api.url}/api/sessions/sess-llm/fork`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ from_seq: 2, name: "replay-check" }),
    });
    assert.equal(forkRes.status, 201);
    const { new_session_id: forkId } = await forkRes.json();

    const rep1 = await fetch(`${proxy.url}/openai/v1/chat/completions`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer sk-unit-secret",
        "x-flightrec-session": forkId,
        "x-flightrec-mode": "replay",
      },
      body: JSON.stringify({ model: "gpt-4o-mini", messages: [] }),
    });
    assert.equal(rep1.headers.get("x-flightrec-replayed"), "true");
    assert.equal((await rep1.json()).id, "hit-1");
    assert.equal(upstreamHits, 2);

    const rep2 = await fetch(`${proxy.url}/openai/v1/chat/completions`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer sk-unit-secret",
        "x-flightrec-session": forkId,
        "x-flightrec-mode": "replay",
      },
      body: JSON.stringify({ model: "gpt-4o-mini", stream: true, messages: [] }),
    });
    assert.equal(rep2.headers.get("x-flightrec-replayed"), "true");
    assert.equal(await rep2.text(), sseBody);
    assert.equal(upstreamHits, 2);

    // Request 3 passes forkedAtSeq -> falls through to live upstream without leaking internal headers
    const live3 = await fetch(`${proxy.url}/openai/v1/chat/completions`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer sk-unit-secret",
        "x-flightrec-session": forkId,
        "x-flightrec-mode": "replay",
      },
      body: JSON.stringify({ model: "gpt-4o-mini", messages: [{ role: "user", content: "live" }] }),
    });
    assert.equal(live3.headers.get("x-flightrec-replayed"), null);
    assert.equal((await live3.json()).id, "hit-3");
    assert.equal(upstreamHits, 3);
    assert.equal(lastHeaders["authorization"], "Bearer sk-unit-secret");
    assert.equal(lastHeaders["x-flightrec-mode"], undefined);
  } finally {
    await api.close();
    await proxy.close();
    await new Promise((r) => upstream.close(r));
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("Stage 3: MCP stdio wrapper records tool_call/tool_res and workspace file snapshots (ignoring dist/node_modules)", async () => {
  const dir = makeTempDir("flightrec-t3-");
  const scriptDir = makeTempDir("flightrec-mcp-");
  const mockMcp = path.join(scriptDir, "mock-mcp.mjs");

  try {
    fs.mkdirSync(path.join(dir, "src"), { recursive: true });
    fs.mkdirSync(path.join(dir, "dist"), { recursive: true });
    fs.mkdirSync(path.join(dir, "node_modules", "pkg"), { recursive: true });
    fs.writeFileSync(path.join(dir, "src", "app.ts"), "export const v = 1;\n", "utf8");
    fs.writeFileSync(path.join(dir, "old.txt"), "delete me\n", "utf8");
    fs.writeFileSync(path.join(dir, "dist", "bundle.js"), "ignored\n", "utf8");
    fs.writeFileSync(path.join(dir, "node_modules", "pkg", "index.js"), "ignored\n", "utf8");

    const pre = hashWorkspaceFiles(dir);
    assert.equal(pre.has("dist/bundle.js"), false);
    assert.equal(pre.has("node_modules/pkg/index.js"), false);

    fs.writeFileSync(
      mockMcp,
      `import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";
const ws = process.env.TEST_WS;
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  const msg = JSON.parse(line);
  if (msg.method === "tools/call" && msg.params?.name === "mutate") {
    fs.writeFileSync(path.join(ws, "src", "app.ts"), "export const v = 2;\\n", "utf8");
    fs.writeFileSync(path.join(ws, "created.txt"), "x".repeat(18000), "utf8");
    fs.rmSync(path.join(ws, "old.txt"), { force: true });
    fs.writeFileSync(path.join(ws, "dist", "new-ignored.js"), "ignored", "utf8");
    process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { content: [{ type: "text", text: "done" }] } }) + "\\n");
  }
});
`,
      "utf8",
    );

    const out = await new Promise((resolve, reject) => {
      const child = spawn(
        process.execPath,
        [CLI_PATH, "wrap", "--dir", dir, "--session", "sess-mcp", "--", process.execPath, mockMcp],
        { env: { ...process.env, TEST_WS: dir }, stdio: ["pipe", "pipe", "pipe"] },
      );
      let stdout = "";
      child.stdout.on("data", (d) => {
        stdout += d.toString("utf8");
        if (stdout.includes("\n")) child.stdin.end();
      });
      child.on("error", reject);
      child.on("close", (code) => {
        if (code !== 0) reject(new Error(`wrap exited ${code}`));
        else resolve(stdout.trim());
      });
      child.stdin.write(
        JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "mutate", arguments: {} } }) + "\n",
      );
    });

    assert.equal(JSON.parse(out).id, 1);

    const api = await startApiServer({ host: "127.0.0.1", port: 0, rootDir: dir });
    try {
      const evData = await (await fetch(`${api.url}/api/sessions/sess-mcp/events`)).json();
      assert.equal(evData.events.length, 2);
      assert.equal(evData.events[0].eventType, "tool_call");
      assert.equal(evData.events[1].eventType, "tool_res");
      assert.equal(evData.events[1].snapshots.length, 3);

      const ops = new Map(evData.events[1].snapshots.map((s) => [s.filePath, s.operation]));
      assert.equal(ops.get("src/app.ts"), "modify");
      assert.equal(ops.get("created.txt"), "create");
      assert.equal(ops.get("old.txt"), "delete");
      assert.equal(ops.has("dist/new-ignored.js"), false);
    } finally {
      await api.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
    fs.rmSync(scriptDir, { recursive: true, force: true });
  }
});
