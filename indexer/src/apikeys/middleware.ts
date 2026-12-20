import { timingSafeEqual } from "node:crypto";
import type express from "express";
import { sanitizeError } from "../privacy.js";
import type { TenantDirectory } from "../webhooks/tenants.js";
import {
  ApiKeyError,
  MAX_HOURLY_QUOTA,
  MAX_RATE_LIMIT_PER_MINUTE,
  UsageMeter,
  isApiKeyScope,
  type ApiKeyPrincipal,
  type ApiKeyScope,
  type ApiKeyStore,
} from "./store.js";

declare global {
  // eslint-disable-next-line @typescript-eslint/no-namespace
  namespace Express {
    interface Request {
      /** Set by the API-key middleware (issue #811) once a caller is identified. */
      apiKeyPrincipal?: ApiKeyPrincipal;
    }
  }
}

export interface ApiKeysApiConfig {
  /**
   * Enforce authentication on every non-allow-listed route. Defaults to
   * true when the config is supplied; `false` registers only the key
   * management API (which still authenticates its own callers) so keys can
   * be provisioned before enforcement is switched on.
   */
  enabled?: boolean;
  /**
   * Bootstrap/migration credential for the key management API only. It can
   * mint the first `keys:admin` key for any tenant; it grants no data-route
   * access. Presented as a bearer token.
   */
  adminToken?: string;
  /**
   * Keep the pre-#811 credentials working during migration: the analytics
   * bearer token on analytics routes and webhook tenant keys on webhook
   * routes. Default true; set false once every client holds an API key.
   */
  legacyBearer?: boolean;
  /** The analytics bearer token (`ANALYTICS_API_TOKEN`), for the legacy path. */
  legacyAnalyticsToken?: string;
  /** Webhook tenant directory, for the legacy tenant-key path. */
  legacyTenantDirectory?: TenantDirectory;
  defaultRateLimitPerMinute?: number;
  defaultHourlyQuota?: number;
  meterBufferCapacity?: number;
  meterFlushIntervalMs?: number;
  /** Injectable clock for quota/rate-limit tests. */
  now?: () => number;
}

export const DEFAULT_RATE_LIMIT_PER_MINUTE = 300;
export const DEFAULT_HOURLY_QUOTA = 10_000;

/**
 * Routes reachable without a credential when enforcement is on. Everything
 * else defaults to authenticated (fail-closed), including unknown paths.
 */
export const PUBLIC_ROUTES: ReadonlyArray<{ method: string; path: string }> = [
  { method: "GET", path: "/health" },
  { method: "GET", path: "/graphql/schema" },
];

/**
 * Canonical form for scope checks and metering labels. Express routing is
 * case-insensitive and tolerates a trailing slash, so `/STREAMS`,
 * `/Api/Keys/` and `/streams` all reach the same handler; the scope map
 * must agree with the router or case variants misroute — an operator key
 * opening `/STREAMS`, a read key locked out of its own route, the public
 * allow-list not matching `/HEALTH`. Lowercase and strip trailing slashes
 * before comparing anything.
 */
export function normalizePath(path: string): string {
  const lowered = path.toLowerCase();
  return lowered.length > 1 ? lowered.replace(/\/+$/, "") : lowered;
}

/** Scope a route requires, or null for the public allow-list. */
export function requiredScope(method: string, rawPath: string): ApiKeyScope | null {
  const path = normalizePath(rawPath);
  if (PUBLIC_ROUTES.some((route) => route.method === method && route.path === path)) return null;
  if (path === "/api/keys" || path.startsWith("/api/keys/")) return "keys:admin";
  // Rebuild/refresh mutate analytics state; a read key must not reach them.
  if (path === "/api/analytics/rebuild" || path === "/api/analytics/refresh") return "analytics:admin";
  if (path.startsWith("/api/analytics/")) return "analytics:read";
  if (path.startsWith("/api/webhooks/")) return "webhooks:admin";
  // Automation integrations (#813): polling + stream reads + non-custodial
  // draft links are read-surface; a streams:read key may use them, and no
  // unauthenticated caller may (previously fell through to operator:admin
  // under enforcement and to no auth at all without it).
  if (path === "/api/integrations" || path.startsWith("/api/integrations/")) return "streams:read";
  // Payslips (#783): the wallet signature is the identity gate; when key
  // enforcement is on, a streams:read key is the transport gate on top.
  if (path === "/api/payslips") return "streams:read";
  if (path.startsWith("/api/outbox/")) return "outbox:replay";
  if (path === "/graphql") return "streams:read";
  if (path === "/streams" || path.startsWith("/streams/")) return "streams:read";
  if (path.startsWith("/address/")) return "streams:read";
  if (path === "/events/stream") return "streams:read";
  // Signed audit export (#803) and audit log search (#869): operator
  // surfaces, explicit so they can never drift into a read scope by accident.
  if (path === "/api/audit/export" || path === "/api/audit/search") return "operator:admin";
  // Off-ramp operator surface (#778): payout evidence, ingestion writes,
  // and audit export. Explicit operator scope, never a read scope.
  if (path === "/api/offramp" || path.startsWith("/api/offramp/")) return "operator:admin";
  // Data-retention & privacy controls (#807): the PUT rewrites retention
  // config and POST .../run deletes/redacts expired records, so the whole
  // surface is operator-only, explicit for the same reason. (When API-key
  // enforcement is off entirely, index.ts additionally fail-closes the
  // destructive routes instead of serving them unauthenticated.)
  if (path === "/api/privacy/retention" || path.startsWith("/api/privacy/retention/")) return "operator:admin";
  // Governance asset-impact preview (#800): aggregate counts only, but an
  // operator/governance surface, not a tenant read.
  if (path === "/api/policy/asset-impact") return "operator:admin";
  // Resumable backfill progress & management (#892): operator surface,
  // explicit so mutating start/cancel routes can never drift into a read
  // scope. (When API-key enforcement is off, index.ts additionally
  // fail-closes POST start/cancel instead of serving them unauthenticated.)
  if (path === "/api/ingest/backfill" || path.startsWith("/api/ingest/backfill/")) return "operator:admin";
  // Operator surfaces (/metrics, /api/ingest/stats, /api/traces/*,
  // /api/anomaly/*, /api/wasm/*) and anything unrecognised.
  return "operator:admin";
}

/**
 * Literal path segments of every registered route. Metering labels keep
 * only these; anything else is a caller-supplied value and collapses to
 * `:id`, so one key cannot mint unbounded distinct usage rows (or smuggle
 * addresses/amounts into labels) by varying path segments. When a route
 * with a new literal segment is registered, add the segment here or its
 * label degrades to `:id` — safe, just less precise.
 */
const KNOWN_SEGMENTS: ReadonlySet<string> = new Set([
  "address", "as-of", "streams", "history", "proof", "events", "stream",
  "api", "ingest", "stats", "backfill", "cancel", "keys", "usage", "audit", "export", "search", "rotate", "revoke",
  "outbox", "consumers", "status", "flush", "intents", "replay", "retract",
  "traces", "correlate", "wasm", "fallbacks", "plugins", "approve",
  "subscriptions", "graphql", "schema", "health", "metrics",
  "analytics", "accrual", "addresses", "assets", "forecast", "rebuild",
  "refresh", "views",
  "anomaly", "detections", "feedback", "incidents", "promotion", "rules",
  "override", "promote",
  "webhooks", "deliveries", "dlq", "retry", "endpoints", "rotate-secret",
  "offramp", "breaks", "records", "reconcile", "ingest",
  "rotations", "test", "quota", "expire", "sla",
  "privacy", "retention", "run", "report", "policy", "asset-impact",
  "integrations", "poll", "draft-stream", "payslips",
]);

/**
 * Metering label for a request: method + route template. Only known
 * literal segments survive; ids, addresses and anything unrecognised
 * collapse so no address or amount ever lands in a label and label
 * cardinality stays bounded by the route table.
 */
export function routeLabel(method: string, path: string): string {
  const segments = path.split("/").map((segment) => {
    if (segment === "") return segment;
    // Stellar addresses are case-sensitive; check before lowercasing.
    if (/^[GCB][A-Z2-7]{55}$/.test(segment)) return ":address";
    const lowered = segment.toLowerCase();
    return KNOWN_SEGMENTS.has(lowered) ? lowered : ":id";
  });
  // Trailing slash is routing noise, not a distinct route.
  while (segments.length > 1 && segments[segments.length - 1] === "") segments.pop();
  return `${method} ${segments.join("/")}`;
}

function presentedKey(req: express.Request): string | undefined {
  const header = req.headers["x-api-key"];
  if (typeof header === "string" && header.trim() !== "") return header.trim();
  const auth = req.headers.authorization;
  const match = typeof auth === "string" ? /^Bearer\s+(.+)$/i.exec(auth.trim()) : null;
  return match ? match[1].trim() : undefined;
}

function constantTimeEquals(a: string, b: string): boolean {
  const left = Buffer.from(a, "utf8");
  const right = Buffer.from(b, "utf8");
  return left.length === right.length && timingSafeEqual(left, right);
}

interface Window {
  startedMs: number;
  count: number;
}

/**
 * Fixed-window per-key rate limit (minute) and quota (hour). Windows live
 * in memory; the hourly count is seeded from metered usage so a restart
 * does not hand back a spent quota.
 */
class KeyBudgets {
  private readonly minutes = new Map<string, Window>();
  private readonly hours = new Map<string, Window>();

  constructor(private readonly store: ApiKeyStore) {}

  consume(
    principal: ApiKeyPrincipal,
    rateLimit: number,
    hourlyQuota: number,
    nowMs: number
  ): { ok: true; rateRemaining: number; quotaRemaining: number; rateResetMs: number; quotaResetMs: number } | { ok: false; kind: "rate" | "quota"; retryAfterSeconds: number; limit: number } {
    const minuteStart = Math.floor(nowMs / 60_000) * 60_000;
    const hourStart = Math.floor(nowMs / 3_600_000) * 3_600_000;
    let minute = this.minutes.get(principal.keyId);
    if (!minute || minute.startedMs !== minuteStart) {
      minute = { startedMs: minuteStart, count: 0 };
      this.minutes.set(principal.keyId, minute);
    }
    let hour = this.hours.get(principal.keyId);
    if (!hour || hour.startedMs !== hourStart) {
      hour = { startedMs: hourStart, count: this.store.usageThisHour(principal.keyId, nowMs) };
      this.hours.set(principal.keyId, hour);
    }
    if (minute.count >= rateLimit) {
      return { ok: false, kind: "rate", retryAfterSeconds: Math.max(1, Math.ceil((minuteStart + 60_000 - nowMs) / 1000)), limit: rateLimit };
    }
    if (hour.count >= hourlyQuota) {
      return { ok: false, kind: "quota", retryAfterSeconds: Math.max(1, Math.ceil((hourStart + 3_600_000 - nowMs) / 1000)), limit: hourlyQuota };
    }
    minute.count += 1;
    hour.count += 1;
    // Opportunistic pruning so idle keys do not accumulate forever.
    if (this.minutes.size > 4096) {
      for (const [id, window] of this.minutes) if (window.startedMs !== minuteStart) this.minutes.delete(id);
      for (const [id, window] of this.hours) if (window.startedMs !== hourStart) this.hours.delete(id);
    }
    return {
      ok: true,
      rateRemaining: rateLimit - minute.count,
      quotaRemaining: hourlyQuota - hour.count,
      rateResetMs: minuteStart + 60_000,
      quotaResetMs: hourStart + 3_600_000,
    };
  }
}

function sendAuthError(
  req: express.Request,
  res: express.Response,
  status: number,
  code: string,
  error: string,
  extra: Record<string, unknown> = {}
): void {
  // GraphQL clients get the GraphQL error envelope, with the same code;
  // REST clients get the flat { code, error } shape used across the API.
  // Either way the rejection happens before any handler runs, so a quota
  // exhaustion mid-pagination can never leak partial data.
  if (normalizePath(req.path) === "/graphql") {
    res.status(status).json({
      data: null,
      errors: [{ message: error, extensions: { code, ...extra } }],
      ...(typeof extra.retry_after_seconds === "number" ? { retryAfter: extra.retry_after_seconds } : {}),
    });
    return;
  }
  res.status(status).json({ code, error, ...extra });
}

/** Resolve migration credentials; returns null when none applies. */
function legacyPrincipal(config: ApiKeysApiConfig, req: express.Request, scope: ApiKeyScope): ApiKeyPrincipal | null {
  if (config.legacyBearer === false) return null;
  const presented = presentedKey(req);
  if (
    (scope === "analytics:read" || scope === "analytics:admin") &&
    config.legacyAnalyticsToken &&
    presented &&
    constantTimeEquals(presented, config.legacyAnalyticsToken)
  ) {
    // The legacy bearer token is the operator's pre-#811 analytics
    // credential and always covered rebuild/refresh too; migration keeps
    // that reach. It is not a read key and grants nothing outside analytics.
    return {
      keyId: "legacy-analytics",
      tenantId: "legacy",
      scopes: ["analytics:read", "analytics:admin"],
      legacy: true,
      rateLimitPerMinute: null,
      hourlyQuota: null,
    };
  }
  if (scope === "webhooks:admin" && config.legacyTenantDirectory) {
    const header = req.headers["x-streampay-webhook-key"];
    const candidate = typeof header === "string" && header !== "" ? header : presented;
    const principal = config.legacyTenantDirectory.resolveKey(candidate);
    if (principal) {
      return {
        keyId: `legacy-webhook:${principal.keyId}`,
        tenantId: principal.tenantId,
        scopes: ["webhooks:admin"],
        legacy: true,
        rateLimitPerMinute: null,
        hourlyQuota: null,
      };
    }
  }
  return null;
}

function isAdminToken(config: ApiKeysApiConfig, req: express.Request): boolean {
  const presented = presentedKey(req);
  return Boolean(config.adminToken && presented && constantTimeEquals(presented, config.adminToken));
}

/**
 * Authentication + scope + budget middleware. Installed ahead of every
 * route; when enforcement is disabled it is a pass-through and only the
 * management API (which authenticates itself) is active.
 */
export function apiKeyMiddleware(store: ApiKeyStore, config: ApiKeysApiConfig, meter: UsageMeter): express.RequestHandler {
  const budgets = new KeyBudgets(store);
  const now = config.now ?? Date.now;
  return (req, res, next) => {
    if (config.enabled === false) return next();
    const scope = requiredScope(req.method, req.path);
    if (scope === null) return next();

    const nowMs = now();
    let principal: ApiKeyPrincipal | null = null;
    const presented = presentedKey(req);
    if (presented && presented.startsWith("spk_")) {
      const result = store.authenticate(presented, nowMs);
      if (!result.ok) {
        const code = result.reason === "revoked" ? "api_key_revoked" : result.reason === "expired" ? "api_key_expired" : "unauthorized";
        res.setHeader("WWW-Authenticate", 'ApiKey realm="streampay-indexer"');
        return sendAuthError(req, res, 401, code, "a valid API key is required");
      }
      principal = result.principal;
    } else if (scope === "keys:admin" && isAdminToken(config, req)) {
      principal = { keyId: "admin-token", tenantId: "admin", scopes: ["keys:admin"], legacy: true, rateLimitPerMinute: null, hourlyQuota: null };
    } else {
      principal = legacyPrincipal(config, req, scope);
    }

    if (!principal) {
      res.setHeader("WWW-Authenticate", 'ApiKey realm="streampay-indexer"');
      return sendAuthError(req, res, 401, "unauthorized", "a valid API key is required");
    }
    req.apiKeyPrincipal = principal;

    // Meter every authenticated request, including scope/budget rejections.
    const label = routeLabel(req.method, req.path);
    res.on("finish", () => {
      meter.record({ keyId: principal!.keyId, tenantId: principal!.tenantId, atMs: now(), route: label, status: res.statusCode });
    });

    if (!principal.scopes.includes(scope)) {
      return sendAuthError(req, res, 403, "insufficient_scope", `this API key does not carry the ${scope} scope`, {
        required_scope: scope,
      });
    }

    if (!principal.legacy) {
      // Clamp to the hard ceilings as well as validating at creation, so
      // rows minted before the caps (or an over-cap deployment default)
      // are still bounded.
      const rateLimit = Math.min(
        principal.rateLimitPerMinute ?? config.defaultRateLimitPerMinute ?? DEFAULT_RATE_LIMIT_PER_MINUTE,
        MAX_RATE_LIMIT_PER_MINUTE
      );
      const hourlyQuota = Math.min(
        principal.hourlyQuota ?? config.defaultHourlyQuota ?? DEFAULT_HOURLY_QUOTA,
        MAX_HOURLY_QUOTA
      );
      const budget = budgets.consume(principal, rateLimit, hourlyQuota, nowMs);
      if (!budget.ok) {
        res.setHeader("Retry-After", String(budget.retryAfterSeconds));
        res.setHeader(budget.kind === "rate" ? "X-RateLimit-Limit" : "X-Quota-Limit", String(budget.limit));
        res.setHeader(budget.kind === "rate" ? "X-RateLimit-Remaining" : "X-Quota-Remaining", "0");
        return sendAuthError(
          req,
          res,
          429,
          budget.kind === "rate" ? "rate_limited" : "quota_exceeded",
          budget.kind === "rate" ? "API key rate limit exceeded" : "API key hourly quota exceeded",
          { retry_after_seconds: budget.retryAfterSeconds, limit: budget.limit, window: budget.kind === "rate" ? "minute" : "hour" }
        );
      }
      res.setHeader("X-RateLimit-Limit", String(rateLimit));
      res.setHeader("X-RateLimit-Remaining", String(budget.rateRemaining));
      res.setHeader("X-RateLimit-Reset", String(Math.floor(budget.rateResetMs / 1000)));
      res.setHeader("X-Quota-Limit", String(hourlyQuota));
      res.setHeader("X-Quota-Remaining", String(budget.quotaRemaining));
      res.setHeader("X-Quota-Reset", String(Math.floor(budget.quotaResetMs / 1000)));
    }
    return next();
  };
}

interface Manager {
  /** Null for the admin token, which may act for any tenant. */
  tenantId: string | null;
  actor: string;
}

/**
 * Key management API: create/list/rotate/revoke, usage and audit reads.
 * Callers are the admin token (any tenant) or a `keys:admin` key (its own
 * tenant only — another tenant's key ids read as 404).
 */
export function registerApiKeyRoutes(app: express.Express, store: ApiKeyStore, config: ApiKeysApiConfig, meter: UsageMeter): void {
  const now = config.now ?? Date.now;

  const authorize = (req: express.Request, res: express.Response): Manager | null => {
    const principal = req.apiKeyPrincipal;
    if (principal && principal.scopes.includes("keys:admin")) {
      return principal.keyId === "admin-token"
        ? { tenantId: null, actor: "admin-token" }
        : { tenantId: principal.tenantId, actor: principal.keyId };
    }
    // Enforcement disabled (provisioning mode): authenticate here instead.
    if (isAdminToken(config, req)) return { tenantId: null, actor: "admin-token" };
    const presented = presentedKey(req);
    if (presented?.startsWith("spk_")) {
      const result = store.authenticate(presented, now());
      if (result.ok && result.principal.scopes.includes("keys:admin")) {
        return { tenantId: result.principal.tenantId, actor: result.principal.keyId };
      }
      if (result.ok) {
        sendAuthError(req, res, 403, "insufficient_scope", "this API key does not carry the keys:admin scope", { required_scope: "keys:admin" });
        return null;
      }
    }
    res.setHeader("WWW-Authenticate", 'ApiKey realm="streampay-indexer"');
    sendAuthError(req, res, 401, "unauthorized", "a keys:admin API key or the admin token is required");
    return null;
  };

  const handle =
    (handler: (manager: Manager, req: express.Request, res: express.Response) => unknown) =>
    (req: express.Request, res: express.Response): void => {
      const manager = authorize(req, res);
      if (!manager) return;
      try {
        const result = handler(manager, req, res);
        if (result !== undefined && !res.headersSent) res.json(result);
      } catch (err: unknown) {
        if (err instanceof ApiKeyError) {
          res.status(err.status).json({ code: err.code, error: err.message });
          return;
        }
        res.status(500).json({ code: "internal_error", error: sanitizeError(err) });
      }
    };

  const tenantFor = (manager: Manager, requested: unknown): string => {
    if (manager.tenantId !== null) {
      if (typeof requested === "string" && requested !== "" && requested !== manager.tenantId) {
        throw new ApiKeyError(403, "tenant_mismatch", "a keys:admin key can only manage its own tenant");
      }
      return manager.tenantId;
    }
    if (typeof requested !== "string" || requested === "") {
      throw new ApiKeyError(400, "tenant_required", "tenant_id is required when using the admin token");
    }
    return requested;
  };

  app.post(
    "/api/keys",
    handle((manager, req, res) => {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const tenantId = tenantFor(manager, body.tenant_id);
      const scopes = Array.isArray(body.scopes) ? body.scopes.filter(isApiKeyScope) : [];
      if (Array.isArray(body.scopes) && scopes.length !== body.scopes.length) {
        throw new ApiKeyError(400, "invalid_scopes", "scopes contains an unknown scope");
      }
      // Privilege-escalation guard: operator:admin is the deployment-wide
      // scope, so only the admin token may grant it. A tenant keys:admin
      // key minting one would promote itself out of its tenant.
      if (manager.tenantId !== null && scopes.includes("operator:admin")) {
        throw new ApiKeyError(403, "scope_not_grantable", "only the admin token can grant the operator:admin scope");
      }
      let expiresAtMs: number | null = null;
      if (body.expires_at !== undefined && body.expires_at !== null) {
        expiresAtMs = typeof body.expires_at === "number" ? body.expires_at : Date.parse(String(body.expires_at));
        if (!Number.isFinite(expiresAtMs)) throw new ApiKeyError(400, "invalid_expiry", "expires_at must be an ISO timestamp or epoch ms");
      }
      const created = store.createKey(
        {
          tenantId,
          name: typeof body.name === "string" ? body.name : "",
          scopes,
          expiresAtMs,
          rateLimitPerMinute: typeof body.rate_limit_per_minute === "number" ? body.rate_limit_per_minute : null,
          hourlyQuota: typeof body.hourly_quota === "number" ? body.hourly_quota : null,
        },
        manager.actor,
        now()
      );
      res.status(201);
      // The plaintext is disclosed here and never again.
      return { ...created.key, key: created.plaintext };
    })
  );

  app.get(
    "/api/keys",
    handle((manager, req) => {
      const tenantId = tenantFor(manager, req.query.tenant_id);
      return { tenant_id: tenantId, keys: store.listKeys(tenantId, now()) };
    })
  );

  app.post(
    "/api/keys/:id/rotate",
    handle((manager, req) => {
      const id = String(req.params.id ?? "");
      // Same escalation guard as creation: rotation hands back a fresh
      // plaintext, so a tenant key must not rotate an operator:admin key
      // into its own hands. Revoking one stays allowed (defensive).
      if (manager.tenantId !== null) {
        const existing = store.getKey(id, manager.tenantId, now());
        if (existing?.scopes.includes("operator:admin")) {
          throw new ApiKeyError(403, "scope_not_grantable", "only the admin token can rotate an operator:admin key");
        }
      }
      const rotated = store.rotateKey(id, manager.tenantId, manager.actor, now());
      return { ...rotated.key, key: rotated.plaintext };
    })
  );

  app.post(
    "/api/keys/:id/revoke",
    handle((manager, req) => store.revokeKey(String(req.params.id ?? ""), manager.tenantId, manager.actor, now()))
  );

  app.delete(
    "/api/keys/:id",
    handle((manager, req) => store.revokeKey(String(req.params.id ?? ""), manager.tenantId, manager.actor, now()))
  );

  const usage = (manager: Manager, req: express.Request, keyId?: string): unknown => {
    meter.flush();
    const tenantId = tenantFor(manager, req.query.tenant_id);
    if (keyId !== undefined && !store.getKey(keyId, tenantId, now())) {
      throw new ApiKeyError(404, "not_found", "api key not found");
    }
    const from = typeof req.query.from === "string" ? Date.parse(req.query.from) : undefined;
    const to = typeof req.query.to === "string" ? Date.parse(req.query.to) : undefined;
    if (from !== undefined && !Number.isFinite(from)) throw new ApiKeyError(400, "invalid_range", "from must be an ISO timestamp");
    if (to !== undefined && !Number.isFinite(to)) throw new ApiKeyError(400, "invalid_range", "to must be an ISO timestamp");
    return {
      tenant_id: tenantId,
      usage: store.queryUsage({ tenantId, keyId, fromMs: from, toMs: to }),
      metering: { dropped: meter.dropped, buffered: meter.buffered },
    };
  };

  app.get("/api/keys/usage", handle((manager, req) => usage(manager, req)));
  app.get("/api/keys/:id/usage", handle((manager, req) => usage(manager, req, String(req.params.id ?? ""))));

  app.get(
    "/api/keys/audit",
    handle((manager, req) => {
      const tenantId = tenantFor(manager, req.query.tenant_id);
      const limit = Number(req.query.limit ?? 100);
      return { tenant_id: tenantId, audit: store.listAudit(tenantId, Number.isInteger(limit) ? limit : 100) };
    })
  );
}
