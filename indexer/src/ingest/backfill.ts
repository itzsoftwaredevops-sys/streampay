/**
 * Resumable ledger backfill manager and progress store (issue #892).
 *
 * Bridges the parallel ingest primitives (`planWindows`, `IngestSequencer`,
 * `StreamStore.ingestPage`) with `ReplayCheckpointStore` so operators can
 * trigger bounded historical backfills, observe real-time progress (watermark,
 * percent, throughput rate, ETA, remaining gaps), cancel in-flight jobs, and
 * resume interrupted runs across process restarts without double-applying or
 * regressing the live ingest watermark.
 */

import { createHash, randomUUID } from "node:crypto";
import type Database from "better-sqlite3";
import type { StreamStore } from "../store.js";
import type { DecodedEvent, RpcEvent } from "../types.js";
import { buildMerkleTree } from "../proof.js";
import { ReplayCheckpointStore } from "../replay/checkpoint.js";
import type { EventSource } from "./pipeline.js";
import { planWindows, type LedgerWindow } from "./planner.js";
import type { IngestSequencer } from "./sequencer.js";

const BACKFILL_RANGE_LEAF_PREFIX = "STREAMPAY_BACKFILL_EVENT_LEAF_V1\0";

/**
 * Computes a deterministic Merkle root over the durable `events` journal rows
 * within `[fromLedger .. throughLedger]`.
 *
 * Scoping the checkpoint digest to the backfill's own committed ledger range
 * keeps resume verification safe while live ingest advances ahead at
 * `ledger > throughLedger` (no false mismatches from live traffic), while still
 * failing loudly if the checkpoint or already-committed range is corrupted.
 */
export function computeBackfillRangeRoot(
  db: Database.Database,
  fromLedger: number,
  throughLedger: number,
): string {
  const rows = db
    .prepare(
      `SELECT id, stream_id, name, ledger, payload
       FROM events
       WHERE ledger >= ? AND ledger <= ?
       ORDER BY ledger ASC, id ASC`,
    )
    .all(fromLedger, throughLedger) as Array<{
    id: string;
    stream_id: string | null;
    name: string;
    ledger: number;
    payload: string;
  }>;

  const leaves = rows.map((row) =>
    createHash("sha256")
      .update(BACKFILL_RANGE_LEAF_PREFIX)
      .update(
        JSON.stringify([row.id, row.stream_id ?? null, row.name, Number(row.ledger), row.payload]),
      )
      .digest("hex"),
  );
  return buildMerkleTree(leaves).root;
}

export type BackfillJobState =
  | "pending"
  | "running"
  | "paused"
  | "completed"
  | "failed"
  | "cancelled";

const ACTIVE_STATES: ReadonlySet<BackfillJobState> = new Set(["pending", "running", "paused"]);
const TERMINAL_STATES: ReadonlySet<BackfillJobState> = new Set(["completed", "failed", "cancelled"]);

export const DEFAULT_BACKFILL_MAX_RANGE_LEDGERS = 100_000;
export const DEFAULT_BACKFILL_MAX_HISTORY = 100;
export const DEFAULT_BACKFILL_WINDOW_LEDGERS = 20;
export const DEFAULT_BACKFILL_PAGE_LIMIT = 1_000;
export const DEFAULT_BACKFILL_MAX_PAGES_PER_WINDOW = 8;
export const DEFAULT_BACKFILL_MAX_RETRIES = 3;
export const DEFAULT_BACKFILL_RETRY_DELAY_MS = 500;

export class BackfillValidationError extends Error {
  readonly code = "BACKFILL_INVALID_RANGE";
  constructor(message: string) {
    super(message);
    this.name = "BackfillValidationError";
  }
}

export class BackfillConflictError extends Error {
  readonly code = "BACKFILL_OVERLAP_CONFLICT";
  constructor(
    message: string,
    readonly conflictingJobId: string,
  ) {
    super(message);
    this.name = "BackfillConflictError";
  }
}

export class BackfillStateRootMismatchError extends Error {
  readonly code = "BACKFILL_STATE_ROOT_MISMATCH";
  constructor(
    readonly jobId: string,
    readonly watermark: number,
    readonly expectedStateRoot: string,
    readonly actualStateRoot: string,
  ) {
    super(
      `backfill job ${jobId} checkpoint state root mismatch at watermark ${watermark}: ` +
        `expected ${expectedStateRoot}, got ${actualStateRoot}`,
    );
    this.name = "BackfillStateRootMismatchError";
  }
}

export interface BackfillStartRequest {
  fromLedger: number;
  toLedger: number;
  tenantId?: string;
}

export interface BackfillJobRecord {
  id: string;
  tenantId: string;
  fromLedger: number;
  toLedger: number;
  watermark: number | null;
  state: BackfillJobState;
  error: string | null;
  attempts: number;
  eventsSeen: number;
  eventsInserted: number;
  duplicates: number;
  ledgersProcessed: number;
  createdAt: string;
  startedAt: string | null;
  updatedAt: string;
  completedAt: string | null;
}

export interface BackfillJobStatus {
  id: string;
  tenantId: string;
  range: {
    fromLedger: number;
    toLedger: number;
    totalLedgers: number;
  };
  watermark: number | null;
  completedLedgers: number;
  percent: number;
  rateLedgersPerSec: number | null;
  etaSeconds: number | null;
  gapsRemaining: number;
  state: BackfillJobState;
  error: string | null;
  attempts: number;
  eventsSeen: number;
  eventsInserted: number;
  duplicates: number;
  createdAt: string;
  startedAt: string | null;
  updatedAt: string;
  completedAt: string | null;
}

export interface BackfillManagerConfig {
  store: StreamStore;
  source: EventSource;
  decode: (event: RpcEvent) => DecodedEvent;
  filters: unknown;
  sequencer?: IngestSequencer;
  onWindowComplete?: (fromLedger: number, throughLedger: number) => void;
  pageLimit?: number;
  windowLedgers?: number;
  maxPagesPerWindow?: number;
  maxRangeLedgers?: number;
  maxHistory?: number;
  maxRetries?: number;
  retryDelayMs?: number;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
  /** Optional hook called after each window is committed and checkpointed. */
  onWindowCommitted?: (jobId: string, watermark: number) => void;
}

interface BackfillJobRow {
  id: string;
  tenant_id: string;
  from_ledger: number;
  to_ledger: number;
  watermark: number | null;
  state: BackfillJobState;
  error: string | null;
  attempts: number;
  events_seen: number;
  events_inserted: number;
  duplicates: number;
  ledgers_processed: number;
  created_at: string;
  started_at: string | null;
  updated_at: string;
  completed_at: string | null;
}

function rowToRecord(row: BackfillJobRow): BackfillJobRecord {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    fromLedger: Number(row.from_ledger),
    toLedger: Number(row.to_ledger),
    watermark: row.watermark === null ? null : Number(row.watermark),
    state: row.state,
    error: row.error,
    attempts: Number(row.attempts),
    eventsSeen: Number(row.events_seen),
    eventsInserted: Number(row.events_inserted),
    duplicates: Number(row.duplicates),
    ledgersProcessed: Number(row.ledgers_processed),
    createdAt: row.created_at,
    startedAt: row.started_at,
    updatedAt: row.updated_at,
    completedAt: row.completed_at,
  };
}

export function backfillCheckpointKey(jobId: string): string {
  return `backfill:${jobId}`;
}

/**
 * Durable SQLite store for backfill job metadata and bounded history.
 * Additive (`CREATE TABLE IF NOT EXISTS`); never alters existing tables.
 */
export class BackfillJobStore {
  constructor(private readonly db: Database.Database) {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS backfill_jobs (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL DEFAULT 'default',
        from_ledger INTEGER NOT NULL,
        to_ledger INTEGER NOT NULL,
        watermark INTEGER,
        state TEXT NOT NULL,
        error TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        events_seen INTEGER NOT NULL DEFAULT 0,
        events_inserted INTEGER NOT NULL DEFAULT 0,
        duplicates INTEGER NOT NULL DEFAULT 0,
        ledgers_processed INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        started_at TEXT,
        updated_at TEXT NOT NULL,
        completed_at TEXT
      );
      CREATE INDEX IF NOT EXISTS backfill_jobs_state_tenant
        ON backfill_jobs(tenant_id, state, created_at);
    `);
  }

  insert(record: BackfillJobRecord): void {
    this.db
      .prepare(
        `INSERT INTO backfill_jobs(
          id, tenant_id, from_ledger, to_ledger, watermark, state, error,
          attempts, events_seen, events_inserted, duplicates, ledgers_processed,
          created_at, started_at, updated_at, completed_at
        ) VALUES(
          @id, @tenantId, @fromLedger, @toLedger, @watermark, @state, @error,
          @attempts, @eventsSeen, @eventsInserted, @duplicates, @ledgersProcessed,
          @createdAt, @startedAt, @updatedAt, @completedAt
        )`,
      )
      .run(record);
  }

  get(id: string): BackfillJobRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM backfill_jobs WHERE id = ?")
      .get(id) as BackfillJobRow | undefined;
    return row ? rowToRecord(row) : undefined;
  }

  list(options: { tenantId?: string; limit?: number } = {}): BackfillJobRecord[] {
    const limit = Math.max(1, Math.min(options.limit ?? DEFAULT_BACKFILL_MAX_HISTORY, 500));
    if (options.tenantId) {
      const rows = this.db
        .prepare("SELECT * FROM backfill_jobs WHERE tenant_id = ? ORDER BY created_at DESC, rowid DESC LIMIT ?")
        .all(options.tenantId, limit) as BackfillJobRow[];
      return rows.map(rowToRecord);
    }
    const rows = this.db
      .prepare("SELECT * FROM backfill_jobs ORDER BY created_at DESC, rowid DESC LIMIT ?")
      .all(limit) as BackfillJobRow[];
    return rows.map(rowToRecord);
  }

  listActive(tenantId?: string): BackfillJobRecord[] {
    if (tenantId) {
      const rows = this.db
        .prepare(
          "SELECT * FROM backfill_jobs WHERE tenant_id = ? AND state IN ('pending', 'running', 'paused') ORDER BY created_at ASC, rowid ASC",
        )
        .all(tenantId) as BackfillJobRow[];
      return rows.map(rowToRecord);
    }
    const rows = this.db
      .prepare(
        "SELECT * FROM backfill_jobs WHERE state IN ('pending', 'running', 'paused') ORDER BY created_at ASC, rowid ASC",
      )
      .all() as BackfillJobRow[];
    return rows.map(rowToRecord);
  }

  /**
   * Global store-wide overlap guard: because all tenants share one SQLite
   * event journal and stream projection store, any active job overlapping
   * `[fromLedger .. toLedger]` conflicts regardless of tenant.
   */
  findOverlappingActive(fromLedger: number, toLedger: number): BackfillJobRecord | undefined {
    const row = this.db
      .prepare(
        `SELECT * FROM backfill_jobs
         WHERE state IN ('pending', 'running', 'paused')
           AND from_ledger <= ?
           AND to_ledger >= ?
         LIMIT 1`,
      )
      .get(toLedger, fromLedger) as BackfillJobRow | undefined;
    return row ? rowToRecord(row) : undefined;
  }

  update(record: BackfillJobRecord): void {
    this.db
      .prepare(
        `UPDATE backfill_jobs
         SET watermark = CASE
               WHEN watermark IS NULL THEN @watermark
               WHEN @watermark IS NULL THEN watermark
               WHEN @watermark > watermark THEN @watermark
               ELSE watermark
             END,
             state = @state,
             error = @error,
             attempts = @attempts,
             events_seen = @eventsSeen,
             events_inserted = @eventsInserted,
             duplicates = @duplicates,
             ledgers_processed = @ledgersProcessed,
             started_at = @startedAt,
             updated_at = @updatedAt,
             completed_at = @completedAt
         WHERE id = @id`,
      )
      .run(record);
  }

  /** Keep terminal job history bounded while never pruning active jobs. */
  pruneHistory(maxHistory: number, checkpoints?: ReplayCheckpointStore): number {
    const keep = Math.max(1, Math.floor(maxHistory));
    const stale = this.db
      .prepare(
        `SELECT id FROM backfill_jobs
         WHERE state IN ('completed', 'failed', 'cancelled')
         ORDER BY updated_at DESC, rowid DESC
         LIMIT -1 OFFSET ?`,
      )
      .all(keep) as Array<{ id: string }>;
    if (stale.length === 0) return 0;
    const del = this.db.prepare("DELETE FROM backfill_jobs WHERE id = ?");
    this.db.transaction(() => {
      for (const { id } of stale) {
        del.run(id);
        checkpoints?.clear(backfillCheckpointKey(id));
      }
    })();
    return stale.length;
  }
}

export class BackfillManager {
  readonly jobs: BackfillJobStore;
  readonly checkpoints: ReplayCheckpointStore;
  private readonly pageLimit: number;
  private readonly windowLedgers: number;
  private readonly maxPagesPerWindow: number;
  private readonly maxRangeLedgers: number;
  private readonly maxHistory: number;
  private readonly maxRetries: number;
  private readonly retryDelayMs: number;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly now: () => number;

  private readonly activeLoops = new Map<string, Promise<BackfillJobStatus>>();
  private readonly cancelRequested = new Set<string>();
  private stopped = false;

  constructor(private readonly cfg: BackfillManagerConfig) {
    this.jobs = new BackfillJobStore(cfg.store.db);
    this.checkpoints = new ReplayCheckpointStore(cfg.store.db);
    this.pageLimit = cfg.pageLimit ?? DEFAULT_BACKFILL_PAGE_LIMIT;
    this.windowLedgers = cfg.windowLedgers ?? DEFAULT_BACKFILL_WINDOW_LEDGERS;
    this.maxPagesPerWindow = cfg.maxPagesPerWindow ?? DEFAULT_BACKFILL_MAX_PAGES_PER_WINDOW;
    this.maxRangeLedgers = cfg.maxRangeLedgers ?? DEFAULT_BACKFILL_MAX_RANGE_LEDGERS;
    this.maxHistory = cfg.maxHistory ?? DEFAULT_BACKFILL_MAX_HISTORY;
    this.maxRetries = cfg.maxRetries ?? DEFAULT_BACKFILL_MAX_RETRIES;
    this.retryDelayMs = cfg.retryDelayMs ?? DEFAULT_BACKFILL_RETRY_DELAY_MS;
    this.sleep = cfg.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
    this.now = cfg.now ?? (() => Date.now());
  }

  /**
   * Validates the ledger range, enforces the one-active-backfill-per-range/tenant
   * guard, creates the durable job record, and kicks off background execution.
   */
  async start(request: BackfillStartRequest): Promise<BackfillJobStatus> {
    const tenantId = (request.tenantId ?? "default").trim() || "default";
    const { fromLedger, toLedger } = request;

    if (!Number.isSafeInteger(fromLedger) || fromLedger < 1) {
      throw new BackfillValidationError("fromLedger must be a positive integer");
    }
    if (!Number.isSafeInteger(toLedger) || toLedger < 1) {
      throw new BackfillValidationError("toLedger must be a positive integer");
    }
    if (fromLedger > toLedger) {
      throw new BackfillValidationError(
        `invalid range: fromLedger (${fromLedger}) must be <= toLedger (${toLedger})`,
      );
    }
    const span = toLedger - fromLedger + 1;
    if (span > this.maxRangeLedgers) {
      throw new BackfillValidationError(
        `range size ${span} exceeds maximum allowed ${this.maxRangeLedgers} ledgers`,
      );
    }

    const head = await this.cfg.source.getLatestLedger();
    if (toLedger > head.sequence) {
      throw new BackfillValidationError(
        `toLedger (${toLedger}) exceeds latest known ledger (${head.sequence})`,
      );
    }

    const conflict = this.jobs.findOverlappingActive(fromLedger, toLedger);
    if (conflict) {
      throw new BackfillConflictError(
        `active backfill job ${conflict.id} (${conflict.fromLedger}-${conflict.toLedger}) overlaps requested range ${fromLedger}-${toLedger}`,
        conflict.id,
      );
    }

    const nowIso = new Date(this.now()).toISOString();
    const record: BackfillJobRecord = {
      id: `bf_${randomUUID().replace(/-/g, "").slice(0, 16)}`,
      tenantId,
      fromLedger,
      toLedger,
      watermark: null,
      state: "pending",
      error: null,
      attempts: 0,
      eventsSeen: 0,
      eventsInserted: 0,
      duplicates: 0,
      ledgersProcessed: 0,
      createdAt: nowIso,
      startedAt: null,
      updatedAt: nowIso,
      completedAt: null,
    };
    this.jobs.insert(record);
    this.launchLoop(record.id);
    return this.toStatus(this.jobs.get(record.id) ?? record);
  }

  /** Returns the current status of a job, or `undefined` if unknown. */
  getStatus(jobId: string): BackfillJobStatus | undefined {
    const record = this.jobs.get(jobId);
    return record ? this.toStatus(record) : undefined;
  }

  /** Lists recent backfill jobs (active + bounded terminal history). */
  listJobs(options?: { tenantId?: string; limit?: number }): BackfillJobStatus[] {
    return this.jobs.list(options).map((r) => this.toStatus(r));
  }

  /**
   * Cancels an active job. Stops further work, preserves the last durable
   * watermark, and releases the range guard so the range can be re-run later.
   */
  cancel(jobId: string): BackfillJobStatus | undefined {
    const record = this.jobs.get(jobId);
    if (!record) return undefined;
    if (TERMINAL_STATES.has(record.state)) {
      return this.toStatus(record);
    }
    this.cancelRequested.add(jobId);
    const nowIso = new Date(this.now()).toISOString();
    record.state = "cancelled";
    record.updatedAt = nowIso;
    record.completedAt = nowIso;
    this.jobs.update(record);
    this.jobs.pruneHistory(this.maxHistory, this.checkpoints);
    return this.toStatus(this.jobs.get(jobId) ?? record);
  }

  /**
   * Resumes all non-terminal jobs persisted before a process restart.
   * Each job resumes from its durable `ReplayCheckpointStore` watermark.
   */
  resumeActiveJobs(): string[] {
    this.stopped = false;
    const active = this.jobs.listActive();
    const resumed: string[] = [];
    for (const job of active) {
      if (!this.activeLoops.has(job.id)) {
        this.launchLoop(job.id);
        resumed.push(job.id);
      }
    }
    return resumed;
  }

  /** Waits for an in-flight job loop to settle (useful for tests & shutdown). */
  async waitForJob(jobId: string): Promise<BackfillJobStatus | undefined> {
    const loop = this.activeLoops.get(jobId);
    if (loop) {
      await loop;
    }
    return this.getStatus(jobId);
  }

  /**
   * Stops background execution cleanly for process shutdown WITHOUT marking
   * active jobs cancelled — their checkpoints remain durable for resume.
   */
  async stop(): Promise<void> {
    this.stopped = true;
    await Promise.allSettled([...this.activeLoops.values()]);
  }

  private launchLoop(jobId: string): void {
    const promise = this.runJob(jobId).finally(() => {
      this.activeLoops.delete(jobId);
      this.cancelRequested.delete(jobId);
    });
    this.activeLoops.set(jobId, promise);
  }

  private async runJob(jobId: string): Promise<BackfillJobStatus> {
    const record = this.jobs.get(jobId);
    if (!record) {
      throw new Error(`backfill job ${jobId} not found`);
    }
    if (TERMINAL_STATES.has(record.state)) {
      return this.toStatus(record);
    }

    // Verify durable checkpoint integrity for `[fromLedger .. checkpoint.watermark]`
    // on resume before applying anything. Scoped to the backfill's committed
    // range so live ingest advancing at `ledger > watermark` never false-fails resume.
    const cpKey = backfillCheckpointKey(jobId);
    const checkpoint = this.checkpoints.get(cpKey);
    if (checkpoint) {
      const actualRoot = computeBackfillRangeRoot(
        this.cfg.store.db,
        record.fromLedger,
        checkpoint.watermark,
      );
      if (actualRoot !== checkpoint.stateRoot) {
        const mismatch = new BackfillStateRootMismatchError(
          jobId,
          checkpoint.watermark,
          checkpoint.stateRoot,
          actualRoot,
        );
        const nowIso = new Date(this.now()).toISOString();
        record.state = "failed";
        record.error = mismatch.message;
        record.updatedAt = nowIso;
        record.completedAt = nowIso;
        this.jobs.update(record);
        this.jobs.pruneHistory(this.maxHistory, this.checkpoints);
        return this.toStatus(this.jobs.get(jobId) ?? record);
      }
      if (record.watermark === null || checkpoint.watermark > record.watermark) {
        record.watermark = checkpoint.watermark;
      }
    }

    const startNowIso = new Date(this.now()).toISOString();
    record.state = "running";
    record.startedAt ??= startNowIso;
    record.error = null;
    record.updatedAt = startNowIso;
    this.jobs.update(record);

    const startFrom = record.watermark !== null ? record.watermark + 1 : record.fromLedger;
    const windows = startFrom <= record.toLedger
      ? planWindows(startFrom, record.toLedger, {
          windowLedgers: this.windowLedgers,
          maxWindowsPerTick: Math.ceil((record.toLedger - startFrom + 1) / this.windowLedgers) + 1,
        })
      : [];

    for (const window of windows) {
      if (this.isCancelled(jobId) || this.stopped) {
        return this.finishStoppedOrCancelled(jobId, record);
      }

      const result = await this.executeWindowWithRetry(jobId, record, window);
      if (!result.ok) {
        // Either cancelled, stopped, or retries exhausted (already persisted).
        return this.toStatus(this.jobs.get(jobId) ?? record);
      }
    }

    if (this.isCancelled(jobId) || this.stopped) {
      return this.finishStoppedOrCancelled(jobId, record);
    }

    const doneIso = new Date(this.now()).toISOString();
    record.state = "completed";
    record.watermark = record.toLedger;
    record.error = null;
    record.updatedAt = doneIso;
    record.completedAt = doneIso;
    this.jobs.update(record);
    this.jobs.pruneHistory(this.maxHistory, this.checkpoints);
    return this.toStatus(this.jobs.get(jobId) ?? record);
  }

  private async executeWindowWithRetry(
    jobId: string,
    record: BackfillJobRecord,
    window: LedgerWindow,
  ): Promise<{ ok: boolean }> {
    let cursorLedger = window.from;
    let consecutiveErrors = 0;

    while (cursorLedger <= window.to) {
      if (this.isCancelled(jobId) || this.stopped) {
        this.finishStoppedOrCancelled(jobId, record);
        return { ok: false };
      }

      const subWindow: LedgerWindow = { from: cursorLedger, to: window.to };
      try {
        const read = await this.readWindow(subWindow);

        if (this.isCancelled(jobId) || this.stopped) {
          this.finishStoppedOrCancelled(jobId, record);
          return { ok: false };
        }

        if (read.through < subWindow.from) {
          throw new Error(
            `RPC lagging or empty response for window ${subWindow.from}-${subWindow.to}`,
          );
        }

        this.commitWindow(record, subWindow.from, read.through, read.events);
        consecutiveErrors = 0;
        cursorLedger = read.through + 1;
        this.cfg.onWindowCommitted?.(jobId, read.through);
      } catch (err) {
        if (this.isCancelled(jobId) || this.stopped) {
          this.finishStoppedOrCancelled(jobId, record);
          return { ok: false };
        }

        consecutiveErrors += 1;
        const message = err instanceof Error ? err.message : String(err);
        const errIso = new Date(this.now()).toISOString();
        record.attempts += 1;
        record.error = message;
        record.updatedAt = errIso;

        if (consecutiveErrors > this.maxRetries) {
          record.state = "failed";
          record.completedAt = errIso;
          this.jobs.update(record);
          this.jobs.pruneHistory(this.maxHistory, this.checkpoints);
          return { ok: false };
        }

        record.state = "paused";
        this.jobs.update(record);
        await this.sleep(this.retryDelayMs);

        if (this.isCancelled(jobId) || this.stopped) {
          this.finishStoppedOrCancelled(jobId, record);
          return { ok: false };
        }

        record.state = "running";
        record.updatedAt = new Date(this.now()).toISOString();
        this.jobs.update(record);
      }
    }

    return { ok: true };
  }

  private async readWindow(window: LedgerWindow): Promise<{ events: DecodedEvent[]; through: number }> {
    const collected: RpcEvent[] = [];
    let cursor: string | undefined;
    let pages = 0;

    for (;;) {
      if (pages >= this.maxPagesPerWindow) {
        if (collected.length === 0) {
          return { events: [], through: window.from - 1 };
        }
        const through = Number(collected[collected.length - 1].ledger) - 1;
        if (through < window.from) {
          throw new Error(
            `ledger ${window.from} holds more than ${this.maxPagesPerWindow * this.pageLimit} events`,
          );
        }
        return { events: this.decodeAll(collected), through };
      }

      const page = await this.cfg.source.getEvents({
        ...(cursor ? { cursor } : { startLedger: window.from }),
        filters: this.cfg.filters,
        pagination: { limit: this.pageLimit },
        xdrFormat: "base64",
      });
      pages += 1;

      let overflowed = false;
      for (const event of page.events) {
        if (Number(event.ledger) <= window.to) {
          collected.push(event);
        } else {
          overflowed = true;
          break;
        }
      }

      if (overflowed) {
        return { events: this.decodeAll(collected), through: window.to };
      }

      if (page.events.length < this.pageLimit) {
        const reachedTip = page.latestLedger >= window.to;
        return {
          events: this.decodeAll(collected),
          through: reachedTip ? window.to : Math.max(window.from - 1, page.latestLedger),
        };
      }

      if (!page.cursor) {
        throw new Error(`window ${window.from}-${window.to}: full page without cursor`);
      }
      cursor = page.cursor;
    }
  }

  private decodeAll(events: RpcEvent[]): DecodedEvent[] {
    const decoded: DecodedEvent[] = [];
    for (const event of events) {
      try {
        decoded.push(this.cfg.decode(event));
      } catch (err) {
        console.warn(
          `[backfill] undecodable event ${event.id} skipped:`,
          err instanceof Error ? err.message : String(err),
        );
      }
    }
    return decoded;
  }

  private commitWindow(
    record: BackfillJobRecord,
    fromLedger: number,
    throughLedger: number,
    events: DecodedEvent[],
  ): void {
    // Preserve live ingest watermark monotonicity: never let a historical
    // backfill regress `lastLedger` below the live head.
    const existingLastRaw = this.cfg.store.getState("lastLedger");
    const existingLast =
      existingLastRaw !== undefined && /^\d+$/.test(existingLastRaw) ? Number(existingLastRaw) : 0;
    const monotonicLastLedger = Math.max(existingLast, throughLedger);

    const summary = this.cfg.store.ingestPage(events, undefined, monotonicLastLedger);

    if (this.cfg.sequencer) {
      for (const event of events) {
        this.cfg.sequencer.classify(event);
      }
      this.cfg.sequencer.backfillWindow({ from: fromLedger, to: throughLedger }, "backfill");
    }

    if (throughLedger >= fromLedger) {
      this.cfg.onWindowComplete?.(fromLedger, throughLedger);
    }

    const nowIso = new Date(this.now()).toISOString();
    const stateRoot = computeBackfillRangeRoot(
      this.cfg.store.db,
      record.fromLedger,
      throughLedger,
    );
    this.checkpoints.record(backfillCheckpointKey(record.id), throughLedger, stateRoot, nowIso);

    record.watermark =
      record.watermark === null ? throughLedger : Math.max(record.watermark, throughLedger);
    record.eventsSeen += summary.seen;
    record.eventsInserted += summary.inserted;
    record.duplicates += summary.duplicates;
    record.ledgersProcessed += Math.max(0, throughLedger - fromLedger + 1);
    record.error = null;
    record.updatedAt = nowIso;
    this.jobs.update(record);
  }

  private isCancelled(jobId: string): boolean {
    if (this.cancelRequested.has(jobId)) return true;
    const current = this.jobs.get(jobId);
    return current?.state === "cancelled";
  }

  private finishStoppedOrCancelled(jobId: string, record: BackfillJobRecord): BackfillJobStatus {
    if (this.isCancelled(jobId)) {
      const nowIso = new Date(this.now()).toISOString();
      record.state = "cancelled";
      record.updatedAt = nowIso;
      record.completedAt ??= nowIso;
      this.jobs.update(record);
      this.jobs.pruneHistory(this.maxHistory, this.checkpoints);
    }
    return this.toStatus(this.jobs.get(jobId) ?? record);
  }

  private computeGapsRemaining(fromLedger: number, toLedger: number): number {
    if (!this.cfg.sequencer) return 0;
    let remaining = 0;
    for (const gap of this.cfg.sequencer.activeGaps) {
      const overlapFrom = Math.max(fromLedger, gap.from);
      const overlapTo = Math.min(toLedger, gap.to);
      if (overlapFrom <= overlapTo) {
        remaining += overlapTo - overlapFrom + 1;
      }
    }
    return remaining;
  }

  private toStatus(record: BackfillJobRecord): BackfillJobStatus {
    const totalLedgers = Math.max(1, record.toLedger - record.fromLedger + 1);
    const completedLedgers =
      record.watermark === null
        ? 0
        : Math.max(0, Math.min(record.toLedger, record.watermark) - record.fromLedger + 1);
    const percent = Math.min(100, Math.max(0, Number(((completedLedgers / totalLedgers) * 100).toFixed(2))));

    let rateLedgersPerSec: number | null = null;
    if (completedLedgers > 0 && record.startedAt !== null) {
      const startMs = Date.parse(record.startedAt);
      const endMs = record.completedAt !== null ? Date.parse(record.completedAt) : this.now();
      const elapsedSec = (endMs - startMs) / 1000;
      if (Number.isFinite(elapsedSec) && elapsedSec > 0) {
        const rawRate = completedLedgers / elapsedSec;
        if (Number.isFinite(rawRate) && rawRate > 0) {
          rateLedgersPerSec = Number(rawRate.toFixed(2));
        }
      }
    }

    let etaSeconds: number | null = null;
    if (record.state === "completed") {
      etaSeconds = 0;
    } else if (
      ACTIVE_STATES.has(record.state) &&
      completedLedgers > 0 &&
      rateLedgersPerSec !== null &&
      rateLedgersPerSec > 0
    ) {
      const remaining = Math.max(0, totalLedgers - completedLedgers);
      const rawEta = remaining / rateLedgersPerSec;
      etaSeconds = Number.isFinite(rawEta) ? Number(rawEta.toFixed(2)) : null;
    }

    return {
      id: record.id,
      tenantId: record.tenantId,
      range: {
        fromLedger: record.fromLedger,
        toLedger: record.toLedger,
        totalLedgers,
      },
      watermark: record.watermark,
      completedLedgers,
      percent,
      rateLedgersPerSec,
      etaSeconds,
      gapsRemaining: this.computeGapsRemaining(record.fromLedger, record.toLedger),
      state: record.state,
      error: record.error,
      attempts: record.attempts,
      eventsSeen: record.eventsSeen,
      eventsInserted: record.eventsInserted,
      duplicates: record.duplicates,
      createdAt: record.createdAt,
      startedAt: record.startedAt,
      updatedAt: record.updatedAt,
      completedAt: record.completedAt,
    };
  }
}
