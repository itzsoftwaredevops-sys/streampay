import { MAX_PAGE_SIZE } from "./generated.js";
import { StreamPayError } from "./errors.js";

/** Maximum number of stream ids allowed in a single `withdraw_many` batch call. */
export const MAX_CLAIM_ALL_CHUNK = 20;

/**
 * Follows `offset`/`limit` pages until a short page is returned.
 *
 * The contract clamps `limit` to `MAX_PAGE_SIZE`, so the effective page size
 * is clamped here first; otherwise a caller passing 100 would treat a full
 * 50-id response as the final page. The offset advances by the number of ids
 * actually returned, which stays correct if the on-chain clamp changes.
 */
export async function collectPages<T>(
  fetchPage: (offset: number, limit: number) => Promise<readonly T[]>,
  pageSize: number = MAX_PAGE_SIZE
): Promise<T[]> {
  const limit = Math.max(1, Math.min(pageSize, MAX_PAGE_SIZE));
  const items: T[] = [];
  let offset = 0;
  for (;;) {
    const page = await fetchPage(offset, limit);
    items.push(...page);
    if (page.length < limit) return items;
    offset += page.length;
  }
}

/** Which on-chain address index to walk. */
export type IndexRole = "sender" | "recipient";

/**
 * Minimal page-reader contract accepted by {@link iterateRecipientStreams}.
 * Satisfied by {@link StreamPayClient} and lightweight fake sources in tests.
 */
export interface RecipientStreamsPageSource {
  recipientStreams(params: {
    recipient: string;
    offset: number;
    limit: number;
  }): Promise<readonly bigint[]>;
}

/** Options for {@link iterateRecipientStreams}. */
export interface IterateRecipientStreamsOptions {
  /**
   * Requested page size per RPC call. Clamped to `[1, MAX_PAGE_SIZE]` to match
   * the on-chain view's clamping behavior; defaults to `MAX_PAGE_SIZE`.
   */
  pageSize?: number;
  /**
   * Safety cap on the maximum number of pages fetched before stopping in case
   * an adversarial or continuously shifting index never returns a short page.
   * Defaults to `10_000`.
   */
  maxPages?: number;
}

/**
 * Async generator that walks `recipient_streams` pages for `address` and yields
 * each stream id at most once.
 *
 * Handles:
 * - Page size clamping to `[1, MAX_PAGE_SIZE]` (consistent with {@link collectPages}).
 * - Short or empty final pages (terminates immediately).
 * - Advisory index shifts between pages (dedupes yielded stream ids via a `Set`
 *   and fails loudly with a {@link StreamPayError} if a full page yields zero
 *   previously-unseen ids, preventing silent truncation or infinite loops).
 * - Mid-iteration RPC errors (propagated as-is while previously yielded ids
 *   remain valid to the consumer).
 */
export async function* iterateRecipientStreams(
  source: RecipientStreamsPageSource,
  address: string,
  options: IterateRecipientStreamsOptions = {}
): AsyncGenerator<bigint, void, void> {
  const rawPageSize = options.pageSize ?? MAX_PAGE_SIZE;
  if (!Number.isFinite(rawPageSize) || rawPageSize <= 0) {
    throw new RangeError(`pageSize must be a positive number, got ${rawPageSize}`);
  }
  const limit = Math.max(1, Math.min(Math.trunc(rawPageSize), MAX_PAGE_SIZE));

  const maxPages = options.maxPages ?? 10_000;
  if (!Number.isInteger(maxPages) || maxPages <= 0) {
    throw new RangeError(`maxPages must be a positive integer, got ${maxPages}`);
  }

  const seen = new Set<bigint>();
  let offset = 0;

  for (let pageIndex = 0; pageIndex < maxPages; pageIndex++) {
    const page = await source.recipientStreams({
      recipient: address,
      offset,
      limit,
    });

    let yieldedInPage = 0;
    for (const id of page) {
      if (!seen.has(id)) {
        seen.add(id);
        yieldedInPage += 1;
        yield id;
      }
    }

    if (page.length < limit || page.length === 0) {
      return;
    }

    // If a full page contained only already-seen ids (e.g. duplicate full page
    // from a shifted or stalled index), fail loudly instead of silently
    // truncating claim-all or looping forever.
    if (yieldedInPage === 0) {
      throw new StreamPayError(
        `recipient_streams pagination stalled at offset ${offset}: full page of ${page.length} stream id(s) contained only already-seen ids (duplicate full page)`,
        "transport"
      );
    }

    offset += page.length;
  }
}

/** Duplicate handling policy for {@link planClaimAll}. */
export type DuplicateStreamPolicy = "dedupe" | "reject";

/** Options for {@link planClaimAll}. */
export interface PlanClaimAllOptions {
  /**
   * Maximum number of stream ids per `withdraw_many` chunk.
   * Must be an integer in `[1, MAX_CLAIM_ALL_CHUNK]` (default `20`).
   */
  maxChunk?: number;
  /**
   * How duplicate stream ids in the input are handled:
   * - `"dedupe"` (default): keep the first occurrence in input order.
   * - `"reject"`: throw a `RangeError` if any duplicate id is present.
   */
  duplicates?: DuplicateStreamPolicy;
}

/**
 * Pure planner that splits an iterable of recipient stream ids into non-empty
 * chunks sized for `StreamAdmin.withdraw_many` (`<= 20` ids per call).
 *
 * Preserves input order, never produces empty chunks, and rejects invalid
 * `maxChunk` bounds (`<= 0`, non-integer, or `> 20`).
 */
export function planClaimAll(
  streamIds: Iterable<bigint>,
  options: PlanClaimAllOptions = {}
): bigint[][] {
  const maxChunk = options.maxChunk ?? MAX_CLAIM_ALL_CHUNK;
  if (
    !Number.isInteger(maxChunk) ||
    maxChunk <= 0 ||
    maxChunk > MAX_CLAIM_ALL_CHUNK
  ) {
    throw new RangeError(
      `maxChunk must be an integer between 1 and ${MAX_CLAIM_ALL_CHUNK}, got ${maxChunk}`
    );
  }

  const duplicates: DuplicateStreamPolicy = options.duplicates ?? "dedupe";
  if (duplicates !== "dedupe" && duplicates !== "reject") {
    throw new RangeError(
      `duplicates must be "dedupe" or "reject", got ${String(duplicates)}`
    );
  }

  const seen = new Set<bigint>();
  const uniqueIds: bigint[] = [];
  for (const id of streamIds) {
    if (seen.has(id)) {
      if (duplicates === "reject") {
        throw new RangeError(`Duplicate stream id in planClaimAll input: ${id}`);
      }
      continue;
    }
    seen.add(id);
    uniqueIds.push(id);
  }

  const chunks: bigint[][] = [];
  for (let i = 0; i < uniqueIds.length; i += maxChunk) {
    chunks.push(uniqueIds.slice(i, i + maxChunk));
  }
  return chunks;
}
