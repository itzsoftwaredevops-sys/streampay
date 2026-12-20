/**
 * Tests for the resumable backfill progress API and runner (issue #892).
 */

import { describe, it } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";

import { StreamStore } from "../store.js";
import { createApp } from "../index.js";
import type { RateBudgetSnapshot } from "../rpc-manager.js";
import type { DecodedEvent, EventValue, RpcEvent } from "../types.js";
import { computeReplayStateRoot } from "../replay/engine.js";
import type { EventSource, EventsPage } from "./pipeline.js";
import { IngestSequencer } from "./sequencer.js";
import {
  BackfillConflictError,
  BackfillManager,
  BackfillValidationError,
  backfillCheckpointKey,
} from "./backfill.js";

// ── Test helpers ──────────────────────────────────────────────────────────────

interface EventSpec {
  ledger: number;
  streamId: string;
  name: string;
  data?: Record<string, EventValue>;
}

function makeLifecycleEvents(streamId: string, base: number): EventSpec[] {
  return [
    {
      ledger: base,
      streamId,
      name: "stream_created",
      data: {
        sender: `GSENDER${streamId}`,
        recipient: `GRECIPIENT${streamId}`,
        token: "CTOKEN",
        deposit: "1000000",
        start_time: "1000",
        end_time: "2000",
        cancelable: true,
      },
    },
    { ledger: base + 10, streamId, name: "withdrawn", data: { withdrawn_total: "250000" } },
    { ledger: base + 20, streamId, name: "stream_topped_up", data: { new_deposit: "1500000" } },
  ];
}

function toRpcEvent(spec: EventSpec, idx: number): RpcEvent {
  return {
    id: `${spec.ledger}-${idx}`,
    pagingToken: String(spec.ledger),
    ledger: spec.ledger,
    ledgerClosedAt: new Date(1_700_000_000_000 + spec.ledger * 5_000).toISOString(),
    contractId: "CCONTRACT",
    topic: [spec.name, spec.streamId],
    value: spec.data ?? {},
  };
}

function fakeDecode(event: RpcEvent): DecodedEvent {
  const [name, streamId] = event.topic as string[];
  return {
    id: event.id,
    pagingToken: String(event.ledger),
    ledger: event.ledger,
    ledgerClosedAt: event.ledgerClosedAt,
    contractId: event.contractId,
    name,
    streamId: String(streamId),
    data: (event.value ?? {}) as Record<string, EventValue>,
  };
}

class FakeBackfillRpc implements EventSource {
  readonly events: RpcEvent[];
  latestLedger: number;
  requests = 0;
  failNext = 0;
  failError = "transient RPC 503";
  onGetEvents?: (startLedger: number) => Promise<void> | void;

  constructor(specs: EventSpec[], latestLedger: number) {
    this.events = specs
      .map((s, i) => toRpcEvent(s, i))
      .sort((a, b) => a.ledger - b.ledger || a.id.localeCompare(b.id));
    this.latestLedger = latestLedger;
  }

  async getLatestLedger(): Promise<{ sequence: number }> {
    return { sequence: this.latestLedger };
  }

  async getEvents(params: Record<string, unknown>): Promise<EventsPage> {
    this.requests += 1;
    const startLedger = Number(params.startLedger ?? 1);
    const cursor = typeof params.cursor === "string" ? params.cursor : undefined;
    const limit = Number((params.pagination as { limit?: number } | undefined)?.limit ?? 100);

    if (this.onGetEvents) {
      await this.onGetEvents(startLedger);
    }

    if (this.failNext > 0) {
      this.failNext -= 1;
      throw new Error(this.failError);
    }

    const startIndex = cursor
      ? Math.max(0, this.events.findIndex((e) => e.id === cursor) + 1)
      : this.events.findIndex((e) => e.ledger >= startLedger);

    const slice = startIndex < 0 ? [] : this.events.slice(startIndex, startIndex + limit);
    const last = slice[slice.length - 1];
    return {
      events: slice,
      latestLedger: this.latestLedger,
      cursor: last ? last.id : "",
    };
  }

  getRateBudget(): RateBudgetSnapshot {
    return {
      maxRps: 100,
      burstCapacity: 100,
      availableTokens: 100,
      observedLatencyMs: 10,
      healthyEndpoints: 1,
      hedgedReads: false,
    };
  }
}

async function httpRequest(
  server: http.Server,
  method: string,
  urlPath: string,
  body?: unknown,
  extraHeaders?: Record<string, string>,
): Promise<{ status: number; json: any }> {
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  const payload = body !== undefined ? JSON.stringify(body) : undefined;
  const headers: Record<string, string | number> = {
    ...(extraHeaders ?? {}),
    ...(payload
      ? { "content-type": "application/json", "content-length": Buffer.byteLength(payload) }
      : {}),
  };
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        hostname: "127.0.0.1",
        port: addr.port,
        path: urlPath,
        method,
        headers,
      },
      (res) => {
        let raw = "";
        res.on("data", (chunk) => {
          raw += chunk;
        });
        res.on("end", () => {
          resolve({ status: res.statusCode ?? 0, json: raw ? JSON.parse(raw) : null });
        });
      },
    );
    req.on("error", reject);
    if (payload) req.write(payload);
    req.end();
  });
}

// ── Tests ─────────────────────────────────────────────────────────────────────

describe("BackfillManager & Progress API (#892)", () => {
  it("runs a backfill, advances watermark/percent, resolves sequencer gaps, and completes", async () => {
    const store = new StreamStore(":memory:");
    const sequencer = new IngestSequencer();
    // Simulate a detected gap in ledgers [100..159]
    sequencer.coverWindow({ from: 50, to: 99 });
    sequencer.coverWindow({ from: 160, to: 200 });
    assert.equal(sequencer.activeGaps.length, 1);
    assert.equal(sequencer.activeGaps[0].from, 100);
    assert.equal(sequencer.activeGaps[0].to, 159);

    const specs = [
      ...makeLifecycleEvents("1", 105),
      ...makeLifecycleEvents("2", 130),
    ];
    const rpc = new FakeBackfillRpc(specs, 200);
    let clock = 1_700_000_000_000;
    const seenWatermarks: number[] = [];

    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      sequencer,
      windowLedgers: 20,
      now: () => {
        clock += 1_000;
        return clock;
      },
      onWindowCommitted: (_id, wm) => seenWatermarks.push(wm),
    });

    const started = await manager.start({ fromLedger: 100, toLedger: 159 });
    assert.ok(started.id.startsWith("bf_"));
    assert.deepEqual(started.range, { fromLedger: 100, toLedger: 159, totalLedgers: 60 });

    const finalStatus = await manager.waitForJob(started.id);
    assert.ok(finalStatus);
    assert.equal(finalStatus.state, "completed");
    assert.equal(finalStatus.watermark, 159);
    assert.equal(finalStatus.percent, 100);
    assert.equal(finalStatus.etaSeconds, 0);
    assert.equal(finalStatus.gapsRemaining, 0);
    assert.equal(finalStatus.eventsInserted, specs.length);
    assert.equal(finalStatus.duplicates, 0);
    assert.deepEqual(seenWatermarks, [119, 139, 159]);
    assert.equal(sequencer.activeGaps.length, 0);

    const stream1 = store.getStream("1");
    assert.equal(stream1?.deposit, "1500000");
    assert.equal(stream1?.withdrawn, "250000");
    store.close();
  });

  it("resumes after kill/restart from persisted checkpoint and matches uninterrupted run", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "streampay-backfill-"));
    const dbPath = path.join(tmpDir, "resumed.sqlite");
    const specs = [
      ...makeLifecycleEvents("10", 102),
      ...makeLifecycleEvents("11", 125),
      ...makeLifecycleEvents("12", 150),
    ];

    try {
      // 1) Uninterrupted reference run
      const refStore = new StreamStore(":memory:");
      const refRpc = new FakeBackfillRpc(specs, 200);
      const refManager = new BackfillManager({
        store: refStore,
        source: refRpc,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
      });
      const refJob = await refManager.start({ fromLedger: 100, toLedger: 179 });
      await refManager.waitForJob(refJob.id);
      const expectedRoot = computeReplayStateRoot(refStore.listAllStreams());
      const expectedStreams = refStore.listAllStreams();
      refStore.close();

      // 2) Interrupted run: stop process right after first window (watermark 119)
      const store1 = new StreamStore(dbPath);
      const rpc1 = new FakeBackfillRpc(specs, 200);
      let manager1!: BackfillManager;
      manager1 = new BackfillManager({
        store: store1,
        source: rpc1,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
        onWindowCommitted: (_id, wm) => {
          if (wm >= 119) {
            void manager1.stop();
          }
        },
      });
      const job = await manager1.start({ fromLedger: 100, toLedger: 179 });
      await manager1.waitForJob(job.id);
      const midStatus = manager1.getStatus(job.id);
      assert.ok(midStatus);
      assert.equal(midStatus.watermark, 119);
      assert.equal(midStatus.state, "running");
      store1.close();

      // 3) Restart on the same persisted SQLite database
      const store2 = new StreamStore(dbPath);
      const rpc2 = new FakeBackfillRpc(specs, 200);
      const fetchedStartLedgers: number[] = [];
      rpc2.onGetEvents = (startLedger) => {
        fetchedStartLedgers.push(startLedger);
      };
      const manager2 = new BackfillManager({
        store: store2,
        source: rpc2,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
      });
      const resumedIds = manager2.resumeActiveJobs();
      assert.deepEqual(resumedIds, [job.id]);

      const finalStatus = await manager2.waitForJob(job.id);
      assert.ok(finalStatus);
      assert.equal(finalStatus.state, "completed");
      assert.equal(finalStatus.watermark, 179);
      assert.equal(finalStatus.percent, 100);
      assert.equal(finalStatus.duplicates, 0);
      // Must NOT re-fetch already checkpointed window [100..119]
      assert.ok(fetchedStartLedgers.every((l) => l >= 120));

      const actualRoot = computeReplayStateRoot(store2.listAllStreams());
      assert.equal(actualRoot, expectedRoot);
      assert.deepEqual(store2.listAllStreams(), expectedStreams);

      // Completed status survives another restart
      store2.close();
      const store3 = new StreamStore(dbPath);
      const manager3 = new BackfillManager({
        store: store3,
        source: rpc2,
        decode: fakeDecode,
        filters: [],
      });
      const persisted = manager3.getStatus(job.id);
      assert.equal(persisted?.state, "completed");
      assert.equal(persisted?.watermark, 179);
      store3.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("does not double-apply or regress live ingest watermark when overlapping live head", async () => {
    const store = new StreamStore(":memory:");
    const specs = makeLifecycleEvents("20", 180);
    const decoded = specs.map((s, i) => fakeDecode(toRpcEvent(s, i)));

    // Simulate live ingest already having committed up to ledger 250
    store.ingestPage(decoded, "cursor-250", 250);
    store.setState("ingest_ledger", "250");
    const rootBefore = computeReplayStateRoot(store.listAllStreams());

    const rpc = new FakeBackfillRpc(specs, 250);
    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 25,
    });

    const job = await manager.start({ fromLedger: 170, toLedger: 220 });
    const done = await manager.waitForJob(job.id);
    assert.ok(done);
    assert.equal(done.state, "completed");
    assert.equal(done.eventsInserted, 0);
    assert.equal(done.duplicates, specs.length);
    // Live ingest watermarks MUST NOT regress
    assert.equal(store.getState("lastLedger"), "250");
    assert.equal(store.getState("ingest_ledger"), "250");
    assert.equal(computeReplayStateRoot(store.listAllStreams()), rootBefore);
    store.close();
  });

  it("pauses with visible error on RPC failures and retries until recovery", async () => {
    const store = new StreamStore(":memory:");
    const specs = makeLifecycleEvents("30", 105);
    const rpc = new FakeBackfillRpc(specs, 200);
    rpc.failNext = 2;
    rpc.failError = "RPC 429 rate limited";

    const observedStates: Array<{ state: string; error: string | null }> = [];
    let manager!: BackfillManager;
    let jobId = "";
    manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 20,
      maxRetries: 3,
      retryDelayMs: 1,
      sleep: async () => {
        if (jobId) {
          const st = manager.getStatus(jobId);
          if (st) observedStates.push({ state: st.state, error: st.error });
        }
      },
    });

    const job = await manager.start({ fromLedger: 100, toLedger: 139 });
    jobId = job.id;
    const done = await manager.waitForJob(job.id);
    assert.ok(done);
    assert.equal(done.state, "completed");
    assert.equal(done.error, null);
    assert.equal(done.attempts, 2);
    assert.ok(observedStates.some((s) => s.state === "paused" && s.error === "RPC 429 rate limited"));
    store.close();
  });

  it("returns null ETA (never NaN/Infinity) when progress is zero", async () => {
    const store = new StreamStore(":memory:");
    const rpc = new FakeBackfillRpc([], 500);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    rpc.onGetEvents = async () => {
      await gate;
    };

    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 50,
    });

    const job = await manager.start({ fromLedger: 100, toLedger: 199 });
    const zeroProgress = manager.getStatus(job.id);
    assert.ok(zeroProgress);
    assert.equal(zeroProgress.watermark, null);
    assert.equal(zeroProgress.completedLedgers, 0);
    assert.equal(zeroProgress.percent, 0);
    assert.equal(zeroProgress.rateLedgersPerSec, null);
    assert.equal(zeroProgress.etaSeconds, null);

    release();
    await manager.waitForJob(job.id);
    store.close();
  });

  it("fails loudly on checkpoint state root mismatch on resume without corrupting store", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "streampay-backfill-corrupt-"));
    const dbPath = path.join(tmpDir, "corrupt.sqlite");
    const specs = [
      ...makeLifecycleEvents("40", 105),
      ...makeLifecycleEvents("41", 130),
    ];

    try {
      const store1 = new StreamStore(dbPath);
      const rpc1 = new FakeBackfillRpc(specs, 200);
      let manager1!: BackfillManager;
      manager1 = new BackfillManager({
        store: store1,
        source: rpc1,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
        onWindowCommitted: (_id, wm) => {
          if (wm >= 119) {
            void manager1.stop();
          }
        },
      });
      const job = await manager1.start({ fromLedger: 100, toLedger: 159 });
      await manager1.waitForJob(job.id);

      // Corrupt the persisted checkpoint's state_root
      store1.db
        .prepare("UPDATE replay_checkpoints SET state_root = ? WHERE job = ?")
        .run("deadbeef".repeat(8), backfillCheckpointKey(job.id));
      const streamsBeforeResume = store1.listAllStreams();
      store1.close();

      // Resume: must fail loudly and must NOT apply stream 41
      const store2 = new StreamStore(dbPath);
      const rpc2 = new FakeBackfillRpc(specs, 200);
      const manager2 = new BackfillManager({
        store: store2,
        source: rpc2,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
      });
      manager2.resumeActiveJobs();
      const failed = await manager2.waitForJob(job.id);
      assert.ok(failed);
      assert.equal(failed.state, "failed");
      assert.match(failed.error ?? "", /state root mismatch/i);
      assert.equal(rpc2.requests, 0);
      assert.deepEqual(store2.listAllStreams(), streamsBeforeResume);
      store2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("enforces bounded terminal history while keeping active jobs", async () => {
    const store = new StreamStore(":memory:");
    const rpc = new FakeBackfillRpc([], 500);
    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 10,
      maxHistory: 2,
    });

    for (let i = 0; i < 4; i++) {
      const from = 100 + i * 20;
      const job = await manager.start({ fromLedger: from, toLedger: from + 9 });
      await manager.waitForJob(job.id);
    }

    const jobs = manager.listJobs();
    assert.equal(jobs.length, 2);
    store.close();
  });

  it("HTTP routes validate ranges (400), reject overlaps (409), and support cancel + re-run", async () => {
    const store = new StreamStore(":memory:");
    const specs = [
      ...makeLifecycleEvents("50", 105),
      ...makeLifecycleEvents("51", 130),
    ];
    const rpc = new FakeBackfillRpc(specs, 200);

    let releaseSecondWindow!: () => void;
    let secondWindowHit!: () => void;
    const secondWindowStarted = new Promise<void>((resolve) => {
      secondWindowHit = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      releaseSecondWindow = resolve;
    });
    let pauseOnce = true;
    rpc.onGetEvents = async (startLedger) => {
      if (pauseOnce && startLedger >= 120) {
        pauseOnce = false;
        secondWindowHit();
        await gate;
      }
    };

    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 20,
      maxRangeLedgers: 100,
    });

    const app = createApp(
      store,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      { enabled: true, adminToken: "backfill-admin-token" },
      undefined,
      undefined,
      manager,
    );
    const { plaintext: operatorKey } = store.apiKeys.createKey(
      {
        tenantId: "ops-tenant",
        name: "backfill-ops",
        scopes: ["operator:admin"],
      },
      "test-admin",
      Date.now(),
    );
    const authHeaders = { "x-api-key": operatorKey };
    const server = app.listen(0);

    try {
      // Invalid: from > to
      const badOrder = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 150, toLedger: 100 },
        authHeaders,
      );
      assert.equal(badOrder.status, 400);
      assert.equal(badOrder.json.code, "BACKFILL_INVALID_RANGE");

      // Invalid: future ledger (> 200)
      const future = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 150, toLedger: 250 },
        authHeaders,
      );
      assert.equal(future.status, 400);

      // Invalid: oversized (> 100)
      const oversized = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 1, toLedger: 150 },
        authHeaders,
      );
      assert.equal(oversized.status, 400);

      // Start valid job
      const started = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 100, toLedger: 159 },
        authHeaders,
      );
      assert.equal(started.status, 202);
      assert.equal(started.json.tenantId, "ops-tenant");
      const jobId = started.json.id as string;
      assert.ok(jobId);

      // Wait until first window committed and second window is paused at gate
      await secondWindowStarted;

      // Overlapping start for same tenant -> 409
      const overlap = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 140, toLedger: 180 },
        authHeaders,
      );
      assert.equal(overlap.status, 409);
      assert.equal(overlap.json.conflictingJobId, jobId);

      // Cancel mid-run
      const cancelled = await httpRequest(
        server,
        "POST",
        `/api/ingest/backfill/${jobId}/cancel`,
        undefined,
        authHeaders,
      );
      assert.equal(cancelled.status, 200);
      assert.equal(cancelled.json.state, "cancelled");
      assert.equal(cancelled.json.watermark, 119);

      releaseSecondWindow();
      await manager.waitForJob(jobId);

      // GET status reflects cancelled with final watermark
      const statusRes = await httpRequest(
        server,
        "GET",
        `/api/ingest/backfill/${jobId}`,
        undefined,
        authHeaders,
      );
      assert.equal(statusRes.status, 200);
      assert.equal(statusRes.json.state, "cancelled");
      assert.equal(statusRes.json.watermark, 119);

      // Range can be re-run cleanly after cancel
      const rerun = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 100, toLedger: 159 },
        authHeaders,
      );
      assert.equal(rerun.status, 202);
      const rerunDone = await manager.waitForJob(rerun.json.id as string);
      assert.equal(rerunDone?.state, "completed");
      assert.equal(rerunDone?.watermark, 159);

      // List jobs returns both
      const listRes = await httpRequest(
        server,
        "GET",
        "/api/ingest/backfill",
        undefined,
        authHeaders,
      );
      assert.equal(listRes.status, 200);
      assert.equal(listRes.json.jobs.length, 2);

      // Unknown job -> 404
      const missing = await httpRequest(
        server,
        "GET",
        "/api/ingest/backfill/bf_doesnotexist",
        undefined,
        authHeaders,
      );
      assert.equal(missing.status, 404);
    } finally {
      server.close();
      store.close();
    }
  });

  it("enforces operator:admin auth, fail-closed mode, and tenant binding on backfill start/cancel routes", async () => {
    // 1) Fail closed when API-key enforcement is not enabled.
    const storeOff = new StreamStore(":memory:");
    const managerOff = new BackfillManager({
      store: storeOff,
      source: new FakeBackfillRpc([], 200),
      decode: fakeDecode,
      filters: [],
      windowLedgers: 20,
    });
    const appOff = createApp(
      storeOff,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      managerOff,
    );
    const serverOff = appOff.listen(0);
    try {
      const startOff = await httpRequest(serverOff, "POST", "/api/ingest/backfill", {
        fromLedger: 10,
        toLedger: 20,
      });
      assert.equal(startOff.status, 403);
      assert.equal(startOff.json.code, "backfill_auth_not_configured");

      const cancelOff = await httpRequest(serverOff, "POST", "/api/ingest/backfill/bf_any/cancel");
      assert.equal(cancelOff.status, 403);
      assert.equal(cancelOff.json.code, "backfill_auth_not_configured");
    } finally {
      serverOff.close();
      storeOff.close();
    }

    // 2) With API-key enforcement enabled: unauthenticated -> 401, non-operator -> 403,
    //    tenantId comes from authenticated principal, and cross-tenant cancel -> 403.
    const store = new StreamStore(":memory:");
    const rpc = new FakeBackfillRpc([], 200);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let paused = false;
    rpc.onGetEvents = async () => {
      if (!paused) {
        paused = true;
        await gate;
      }
    };
    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 20,
    });
    const app = createApp(
      store,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      { enabled: true, adminToken: "backfill-admin-token" },
      undefined,
      undefined,
      manager,
    );
    const now = Date.now();
    const readKey = store.apiKeys.createKey(
      {
        tenantId: "tenant-a",
        name: "reader",
        scopes: ["streams:read"],
      },
      "test-admin",
      now,
    ).plaintext;
    const opsA = store.apiKeys.createKey(
      {
        tenantId: "tenant-a",
        name: "ops-a",
        scopes: ["operator:admin"],
      },
      "test-admin",
      now,
    ).plaintext;
    const opsB = store.apiKeys.createKey(
      {
        tenantId: "tenant-b",
        name: "ops-b",
        scopes: ["operator:admin"],
      },
      "test-admin",
      now,
    ).plaintext;
    const server = app.listen(0);

    try {
      // Unauthenticated start & cancel -> 401
      const unauthStart = await httpRequest(server, "POST", "/api/ingest/backfill", {
        fromLedger: 10,
        toLedger: 20,
      });
      assert.equal(unauthStart.status, 401);

      const unauthCancel = await httpRequest(server, "POST", "/api/ingest/backfill/bf_any/cancel");
      assert.equal(unauthCancel.status, 401);

      // Insufficient scope (streams:read) -> 403
      const forbiddenScope = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 10, toLedger: 20 },
        { "x-api-key": readKey },
      );
      assert.equal(forbiddenScope.status, 403);

      // Spoofed tenantId differing from authenticated principal -> 403
      const spoofedTenant = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 10, toLedger: 20, tenantId: "tenant-b" },
        { "x-api-key": opsA },
      );
      assert.equal(spoofedTenant.status, 403);
      assert.equal(spoofedTenant.json.code, "tenant_mismatch");

      // Authenticated operator:admin starts job bound to tenant-a
      const started = await httpRequest(
        server,
        "POST",
        "/api/ingest/backfill",
        { fromLedger: 10, toLedger: 29 },
        { "x-api-key": opsA },
      );
      assert.equal(started.status, 202);
      assert.equal(started.json.tenantId, "tenant-a");
      const jobId = started.json.id as string;

      // Another tenant's operator cannot cancel tenant-a's job -> 403
      const crossTenantCancel = await httpRequest(
        server,
        "POST",
        `/api/ingest/backfill/${jobId}/cancel`,
        undefined,
        { "x-api-key": opsB },
      );
      assert.equal(crossTenantCancel.status, 403);
      assert.equal(crossTenantCancel.json.code, "forbidden");

      // Owning tenant's operator can cancel cleanly -> 200
      const ownCancel = await httpRequest(
        server,
        "POST",
        `/api/ingest/backfill/${jobId}/cancel`,
        undefined,
        { "x-api-key": opsA },
      );
      assert.equal(ownCancel.status, 200);
      assert.equal(ownCancel.json.state, "cancelled");

      release();
      await manager.waitForJob(jobId);
    } finally {
      server.close();
      store.close();
    }
  });

  it("resumes cleanly alongside active live ingest without false state-root mismatch", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "streampay-backfill-live-"));
    const dbPath = path.join(tmpDir, "live-resume.sqlite");
    const historicalSpecs = [
      ...makeLifecycleEvents("60", 102),
      ...makeLifecycleEvents("61", 130),
    ];

    try {
      // 1) Start backfill [100..159] and stop after first window (watermark 119)
      const store1 = new StreamStore(dbPath);
      const rpc1 = new FakeBackfillRpc(historicalSpecs, 300);
      let manager1!: BackfillManager;
      manager1 = new BackfillManager({
        store: store1,
        source: rpc1,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
        onWindowCommitted: (_id, wm) => {
          if (wm >= 119) {
            void manager1.stop();
          }
        },
      });
      const job = await manager1.start({ fromLedger: 100, toLedger: 159 });
      await manager1.waitForJob(job.id);
      assert.equal(manager1.getStatus(job.id)?.watermark, 119);

      // 2) Live ingest advances ahead at ledgers 250..270: creates a brand-new
      //    stream ("99") AND updates stream "60" that was created inside [100..119].
      const liveEvents: DecodedEvent[] = [
        ...makeLifecycleEvents("99", 250).map((s, i) => fakeDecode(toRpcEvent(s, 100 + i))),
        fakeDecode(
          toRpcEvent(
            { ledger: 270, streamId: "60", name: "withdrawn", data: { withdrawn_total: "900000" } },
            200,
          ),
        ),
      ];
      store1.ingestPage(liveEvents, "cursor-270", 270);
      store1.setState("ingest_ledger", "270");
      store1.close();

      // 3) Restart and resume: must succeed without false state-root mismatch,
      //    finish [120..159], and preserve live ingest watermarks and newer state.
      const store2 = new StreamStore(dbPath);
      const rpc2 = new FakeBackfillRpc(historicalSpecs, 300);
      const manager2 = new BackfillManager({
        store: store2,
        source: rpc2,
        decode: fakeDecode,
        filters: [],
        windowLedgers: 20,
      });
      manager2.resumeActiveJobs();
      const done = await manager2.waitForJob(job.id);
      assert.ok(done);
      assert.equal(done.state, "completed");
      assert.equal(done.error, null);
      assert.equal(done.watermark, 159);
      assert.equal(store2.getState("lastLedger"), "270");
      assert.equal(store2.getState("ingest_ledger"), "270");
      // Live stream "99" intact, backfilled stream "61" present, and stream "60" keeps ledger-270 state
      assert.ok(store2.getStream("99"));
      assert.ok(store2.getStream("61"));
      assert.equal(store2.getStream("60")?.withdrawn, "900000");
      assert.equal(store2.getStream("60")?.lastLedger, 270);
      store2.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("rejects overlapping active backfills across different tenants (global store guard)", async () => {
    const store = new StreamStore(":memory:");
    const rpc = new FakeBackfillRpc([], 300);

    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let paused = false;
    rpc.onGetEvents = async (startLedger) => {
      if (!paused && startLedger === 100) {
        paused = true;
        await gate;
      }
    };

    const manager = new BackfillManager({
      store,
      source: rpc,
      decode: fakeDecode,
      filters: [],
      windowLedgers: 20,
    });

    const jobA = await manager.start({ fromLedger: 100, toLedger: 159, tenantId: "tenant-a" });

    // Different tenant with overlapping range MUST be rejected (global store scope)
    await assert.rejects(
      () => manager.start({ fromLedger: 140, toLedger: 180, tenantId: "tenant-b" }),
      (err: unknown) => {
        assert.ok(err instanceof BackfillConflictError);
        assert.equal(err.conflictingJobId, jobA.id);
        return true;
      },
    );

    // Non-overlapping range for another tenant is allowed
    const jobB = await manager.start({ fromLedger: 160, toLedger: 199, tenantId: "tenant-b" });
    assert.ok(jobB.id);

    release();
    await manager.waitForJob(jobA.id);
    await manager.waitForJob(jobB.id);
    store.close();
  });
});
