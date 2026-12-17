import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  MAX_CLAIM_ALL_CHUNK,
  MAX_PAGE_SIZE,
  StreamPayError,
  iterateRecipientStreams,
  planClaimAll,
  type RecipientStreamsPageSource,
} from "../src/index.js";

describe("planClaimAll", () => {
  it("chunks 0, 1, 20, 21, and 41 ids preserving order with no empty chunks", () => {
    assert.deepEqual(planClaimAll([]), []);
    assert.deepEqual(planClaimAll([1n]), [[1n]]);

    const twenty = Array.from({ length: 20 }, (_, i) => BigInt(i + 1));
    assert.deepEqual(planClaimAll(twenty), [twenty]);

    const twentyOne = Array.from({ length: 21 }, (_, i) => BigInt(i + 1));
    const chunks21 = planClaimAll(twentyOne);
    assert.equal(chunks21.length, 2);
    assert.equal(chunks21[0]?.length, 20);
    assert.deepEqual(chunks21[1], [21n]);

    const fortyOne = Array.from({ length: 41 }, (_, i) => BigInt(i + 1));
    const chunks41 = planClaimAll(fortyOne);
    assert.deepEqual(
      chunks41.map((c) => c.length),
      [20, 20, 1]
    );
    assert.deepEqual(chunks41.flat(), fortyOne);
  });

  it("supports custom maxChunk <= 20 and rejects > 20 or non-positive/non-integer sizes", () => {
    assert.deepEqual(planClaimAll([1n, 2n, 3n, 4n, 5n], { maxChunk: 2 }), [
      [1n, 2n],
      [3n, 4n],
      [5n],
    ]);

    for (const bad of [0, -1, 21, MAX_CLAIM_ALL_CHUNK + 1, 2.5, Number.NaN, Infinity]) {
      assert.throws(() => planClaimAll([1n], { maxChunk: bad }), RangeError);
    }
  });

  it("dedupes duplicate ids by default and rejects them when duplicates='reject'", () => {
    assert.deepEqual(planClaimAll([3n, 1n, 3n, 2n, 1n], { maxChunk: 2 }), [
      [3n, 1n],
      [2n],
    ]);

    assert.throws(
      () => planClaimAll([3n, 1n, 3n], { duplicates: "reject" }),
      RangeError
    );
  });
});

describe("iterateRecipientStreams", () => {
  const RECIPIENT = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";

  it("yields each stream id once across multiple pages and terminates on short/empty page", async () => {
    const pages: bigint[][] = [
      [1n, 2n, 3n],
      [4n, 5n, 6n],
      [7n],
    ];
    const calls: Array<{ offset: number; limit: number }> = [];
    const source: RecipientStreamsPageSource = {
      async recipientStreams({ offset, limit }) {
        calls.push({ offset, limit });
        return pages[Math.floor(offset / limit)] ?? [];
      },
    };

    const collected: bigint[] = [];
    for await (const id of iterateRecipientStreams(source, RECIPIENT, { pageSize: 3 })) {
      collected.push(id);
    }

    assert.deepEqual(collected, [1n, 2n, 3n, 4n, 5n, 6n, 7n]);
    assert.deepEqual(calls, [
      { offset: 0, limit: 3 },
      { offset: 3, limit: 3 },
      { offset: 6, limit: 3 },
    ]);
  });

  it("handles advisory index shifts mid-iteration without duplicate yields", async () => {
    // Simulate a new stream inserted at index 0 between page 1 and page 2,
    // causing id 3n to appear on both page 1 and page 2, followed by a short final page.
    let call = 0;
    const source: RecipientStreamsPageSource = {
      async recipientStreams() {
        call += 1;
        if (call === 1) return [1n, 2n, 3n];
        if (call === 2) return [3n, 4n, 5n];
        return [6n];
      },
    };

    const collected: bigint[] = [];
    for await (const id of iterateRecipientStreams(source, RECIPIENT, { pageSize: 3 })) {
      collected.push(id);
    }

    assert.deepEqual(collected, [1n, 2n, 3n, 4n, 5n, 6n]);
    assert.equal(call, 3);
  });

  it("fails loudly on a duplicate full page instead of silently truncating claim-all", async () => {
    let call = 0;
    const source: RecipientStreamsPageSource = {
      async recipientStreams() {
        call += 1;
        if (call === 1) return [1n, 2n, 3n];
        if (call === 2) return [3n, 4n, 5n];
        // Duplicate full page with zero unseen ids must fail loudly, not truncate silently
        return [3n, 4n, 5n];
      },
    };

    const collected: bigint[] = [];
    await assert.rejects(
      async () => {
        for await (const id of iterateRecipientStreams(source, RECIPIENT, { pageSize: 3 })) {
          collected.push(id);
        }
      },
      (err: unknown) => {
        assert.ok(err instanceof StreamPayError);
        assert.match(err.message, /duplicate full page/i);
        return true;
      }
    );

    assert.deepEqual(collected, [1n, 2n, 3n, 4n, 5n]);
    assert.equal(call, 3);
  });

  it("clamps oversized pageSize to MAX_PAGE_SIZE and rejects non-positive pageSize", async () => {
    const seenLimits: number[] = [];
    const source: RecipientStreamsPageSource = {
      async recipientStreams({ limit }) {
        seenLimits.push(limit);
        return [10n];
      },
    };

    const ids: bigint[] = [];
    for await (const id of iterateRecipientStreams(source, RECIPIENT, {
      pageSize: MAX_PAGE_SIZE + 100,
    })) {
      ids.push(id);
    }
    assert.deepEqual(seenLimits, [MAX_PAGE_SIZE]);
    assert.deepEqual(ids, [10n]);

    await assert.rejects(async () => {
      for await (const _ of iterateRecipientStreams(source, RECIPIENT, { pageSize: 0 })) {
        // unreachable
      }
    }, RangeError);
  });

  it("surfaces typed SDK errors mid-iteration while preserving already-yielded results", async () => {
    const sdkErr = new StreamPayError("RPC failed mid-page", "transport");
    let call = 0;
    const source: RecipientStreamsPageSource = {
      async recipientStreams() {
        call += 1;
        if (call === 1) return [100n, 101n];
        throw sdkErr;
      },
    };

    const yielded: bigint[] = [];
    let caught: unknown;
    try {
      for await (const id of iterateRecipientStreams(source, RECIPIENT, { pageSize: 2 })) {
        yielded.push(id);
      }
    } catch (err) {
      caught = err;
    }

    assert.deepEqual(yielded, [100n, 101n]);
    assert.equal(caught, sdkErr);
  });
});
