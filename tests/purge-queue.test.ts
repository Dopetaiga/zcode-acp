/**
 * Durable purge-queue store (proposal 0005) — unit tests that run WITHOUT a
 * live second process: the cross-process file lock's in-process FIFO
 * serializes concurrent callers, so merge-at-write, claim fencing and the
 * disposition state machine are exercised through concurrent in-process
 * mutators, and reclaim liveness through a fake dead pid (the same trick
 * workflow-quota-resume tests use). The store lives under the hermetic test
 * HOME; nothing here runs a purge or touches a real workspace.
 */

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  bumpDeletionGenerations,
  claimPurgeEntry,
  clearPurgeReconcileWait,
  consumePurgeDisposition,
  consumeSettledPurgeEntries,
  expirePurgeEntries,
  MAX_PURGE_ATTEMPTS,
  markPurgeTombstonesApplied,
  pendingPurgeEntries,
  purgeBackoffMs,
  PURGE_CLAIM_DEAD_MS,
  PURGE_CLAIM_STALE_MS,
  PURGE_ENTRY_TTL_MS,
  PURGE_QUEUE_FILENAME,
  PURGE_RECONCILE_DELAY_MS,
  purgeEntryKey,
  readDeletionGeneration,
  readPurgeEntry,
  readPurgeEntries,
  recordPurgeDisposition,
  recordPurgeIntents,
  resetPurgeQueueForTest,
  withPurgeEntry,
  zcodeV2DirForTest,
} from "../src/remote/purge-queue.js";
import { zcodeHomeDir } from "../src/utils.js";

const WS = "/throwaway/ws";
const SIDs = ["sid_a", "sid_b", "sid_c"];
const key = (sid: string): string => purgeEntryKey(WS, sid);

const DEAD_PID = 999_999_999;

beforeEach(() => {
  resetPurgeQueueForTest();
});

afterEach(() => {
  resetPurgeQueueForTest();
});

describe("purge queue store — layout and write-ahead recording", () => {
  it("lives in ~/.zcode/v2/ under the (hermetic) HOME", async () => {
    expect(zcodeV2DirForTest()).toBe(path.join(zcodeHomeDir(), "v2"));
    expect(existsSync(path.join(zcodeV2DirForTest(), PURGE_QUEUE_FILENAME))).toBe(false);
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    expect(existsSync(path.join(zcodeV2DirForTest(), PURGE_QUEUE_FILENAME))).toBe(true);
  });

  it("records intents with the write-ahead phase unset and the current generation", async () => {
    await bumpDeletionGenerations([SIDs[0]!]);
    const result = await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    expect(result).toEqual({ recorded: [key(SIDs[0]!)], mergedInFlight: [] });
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry).toMatchObject({
      workspacePath: WS,
      sid: SIDs[0],
      generation: 1,
      attempts: 0,
      armed: true,
    });
    // Write-ahead phase unset: the tombstone has not committed yet.
    expect(entry?.tombstoneApplied).toBeUndefined();
  });

  it("merge-at-write: sibling entries written by a racing mutator survive", async () => {
    // Two mutators race through the store lock; each must land its own entry.
    await Promise.all([
      recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]),
      recordPurgeIntents([{ workspacePath: WS, sid: SIDs[1]!, armed: true }]),
    ]);
    expect(
      readPurgeEntries()
        .map((e) => e.sid)
        .sort(),
    ).toEqual([SIDs[0], SIDs[1]]);
    // And the on-disk bytes parse back to the same table (temp+rename held).
    const raw = JSON.parse(
      readFileSync(path.join(zcodeV2DirForTest(), PURGE_QUEUE_FILENAME), "utf8"),
    ) as { entries: Record<string, unknown> };
    expect(Object.keys(raw.entries).sort()).toEqual([key(SIDs[0]!), key(SIDs[1]!)].sort());
  });
});

describe("purge queue store — re-request merge (item 4)", () => {
  it("renews the TTL but never resets execution state: unconfirmed stays unconfirmed", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await markPurgeTombstonesApplied([key(SIDs[0]!)]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    expect(claim).toBeDefined();
    await consumePurgeDisposition(
      key(SIDs[0]!),
      claim!.token,
      "unconfirmed",
      "relay lost: timeout",
    );
    const before = readPurgeEntry(key(SIDs[0]!));
    expect(before?.awaitingReconcile).toBe(true);

    // A re-request arrives while the entry is unconfirmed.
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const after = readPurgeEntry(key(SIDs[0]!));
    // No fresh-work restart: reconcile-first state and the attempt budget stay.
    expect(after?.awaitingReconcile).toBe(true);
    expect(after?.attempts).toBe(before?.attempts);
    // Write-ahead phase re-armed (absent = not yet applied; only `true` is stored).
    expect(after?.tombstoneApplied).toBeFalsy();
  });

  it("never silently replaces an active claim — the merge waits", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    const result = await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    expect(result?.mergedInFlight).toEqual([key(SIDs[0]!)]);
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry?.claim?.token).toBe(claim!.token);
    // requestedAt renewed (TTL), execution state untouched.
    expect(entry?.claim?.operationId).toBe(claim!.operationId);
  });
});

describe("purge queue store — per-session retry budgets (item 4)", () => {
  it("a blocked SID burns only its own budget; siblings stay eligible", async () => {
    await recordPurgeIntents(SIDs.map((sid) => ({ workspacePath: WS, sid, armed: true })));
    await markPurgeTombstonesApplied(SIDs.map((sid) => key(sid)));
    const claimA = await claimPurgeEntry(key(SIDs[0]!));
    expect(claimA).toBeDefined();
    await consumePurgeDisposition(key(SIDs[0]!), claimA!.token, "blocked", "running");
    expect(readPurgeEntry(key(SIDs[0]!))?.attempts).toBe(1);
    // Siblings were never touched.
    expect(readPurgeEntry(key(SIDs[1]!))?.attempts).toBe(0);
    expect(readPurgeEntry(key(SIDs[2]!))?.attempts).toBe(0);
    // The blocked entry backs off alone.
    expect(readPurgeEntry(key(SIDs[0]!))!.nextEligibleAt).toBeGreaterThan(Date.now());
    expect(
      pendingPurgeEntries()
        .map((e) => e.sid)
        .sort(),
    ).toEqual([SIDs[1], SIDs[2]]);
  });

  it("the attempts cap retires the entry at claim time", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await withPurgeEntry(key(SIDs[0]!), (e) => e && { ...e, attempts: MAX_PURGE_ATTEMPTS });
    expect(await claimPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
  });

  it("backoff ladder is bounded", () => {
    expect(purgeBackoffMs(1)).toBe(60_000);
    expect(purgeBackoffMs(2)).toBe(120_000);
    expect(purgeBackoffMs(10)).toBe(30 * 60_000);
  });
});

describe("purge queue store — dispositions end to end (item 5)", () => {
  it("completed removes the entry", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    const consumed = await consumePurgeDisposition(key(SIDs[0]!), claim!.token, "completed");
    expect(consumed).toMatchObject({ outcome: "completed", removed: true });
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
  });

  it("terminal retires the entry", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    const consumed = await consumePurgeDisposition(
      key(SIDs[0]!),
      claim!.token,
      "terminal",
      "purge not armed on the executing bridge",
    );
    expect(consumed?.removed).toBe(true);
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
  });

  it("incomplete is receipt-aware retryable — kept, backed off, tombstone state intact", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await markPurgeTombstonesApplied([key(SIDs[0]!)]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    const consumed = await consumePurgeDisposition(
      key(SIDs[0]!),
      claim!.token,
      "incomplete",
      "incomplete: EACCES",
    );
    expect(consumed).toMatchObject({ outcome: "incomplete", removed: false });
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry).toMatchObject({
      attempts: 1,
      tombstoneApplied: true,
      lastError: "incomplete: EACCES",
    });
    // Incomplete is retryable, NOT reconcile-gated (the receipt is upstream's).
    expect(entry?.awaitingReconcile).toBeUndefined();
    // Backed off — NOT immediately eligible (no hammering).
    expect(entry!.nextEligibleAt).toBeGreaterThan(Date.now());
    expect(pendingPurgeEntries()).toEqual([]);
  });

  it("a lost reply after a possible dispatch is unconfirmed — reconcile wait, never a blind retry", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await markPurgeTombstonesApplied([key(SIDs[0]!)]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    const consumed = await consumePurgeDisposition(
      key(SIDs[0]!),
      claim!.token,
      "unconfirmed",
      "execute lost: timeout",
    );
    expect(consumed).toMatchObject({ outcome: "unconfirmed", removed: false });
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry?.awaitingReconcile).toBe(true);
    expect(entry!.nextEligibleAt).toBeGreaterThanOrEqual(
      Date.now() + PURGE_RECONCILE_DELAY_MS - 50,
    );
    // The reconcile dispatch claim re-arms normally.
    const nextClaim = await claimPurgeEntry(key(SIDs[0]!));
    expect(nextClaim?.generation).toBeDefined();
  });

  it("the bridge's ground truth wins: a recorded disposition is first-wins per claim", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    // The executing bridge recorded `completed` inside its critical section;
    // the hub then observed a transport loss and guesses `unconfirmed`.
    await recordPurgeDisposition(key(SIDs[0]!), claim!.token, "completed");
    const consumed = await consumePurgeDisposition(
      key(SIDs[0]!),
      claim!.token,
      "unconfirmed",
      "relay lost",
    );
    expect(consumed?.outcome).toBe("completed");
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
  });

  it("stale claim writes are rejected (fencing)", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const first = await claimPurgeEntry(key(SIDs[0]!));
    // Force a reclaim, then try to write with the SUPERSEDED token.
    await withPurgeEntry(key(SIDs[0]!), (e) => e && { ...e, claim: undefined });
    const second = await claimPurgeEntry(key(SIDs[0]!));
    expect(second?.token).not.toBe(first!.token);
    expect(await recordPurgeDisposition(key(SIDs[0]!), first!.token, "completed")).toBe(false);
    expect(await consumePurgeDisposition(key(SIDs[0]!), first!.token, "completed")).toBeUndefined();
    expect(readPurgeEntry(key(SIDs[0]!))?.disposition).toBeUndefined();
  });
});

describe("purge queue store — claim fencing and reclaim (item 9)", () => {
  it("a live young claim blocks a second claimant", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const first = await claimPurgeEntry(key(SIDs[0]!));
    expect(await claimPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    expect(readPurgeEntry(key(SIDs[0]!))?.claim?.token).toBe(first!.token);
  });

  it("a claim whose disposition was recorded is KNOWN settled — consumed, not stolen", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const first = await claimPurgeEntry(key(SIDs[0]!));
    // The bridge recorded the outcome for this claim.
    await recordPurgeDisposition(key(SIDs[0]!), first!.token, "blocked", "running");
    // The next claim attempt CONSUMES the recorded outcome instead of
    // re-dispatching over it (a settled claim is never stolen mid-flight).
    expect(await claimPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry?.claim).toBeUndefined();
    expect(entry?.disposition).toBeUndefined();
    // The recorded outcome took effect: the blocked attempt armed the backoff.
    expect(entry!.nextEligibleAt).toBeGreaterThan(Date.now());
    // The durable operation identity SURVIVES claim consumption — upstream
    // dedup keeps covering this intent's later re-dispatches.
    expect(entry?.operationId).toBe(first!.operationId);
  });

  it("a dead holder's claim is reclaimable only past the dead grace", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    const first = await claimPurgeEntry(key(SIDs[0]!));
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) => e && { ...e, claim: { ...e.claim!, pid: DEAD_PID } },
    );
    // Fresh dead claim — the execute may still be running on the bridge.
    expect(await claimPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    // Past the dead grace: reclaim, same operationId.
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) => e && { ...e, claim: { ...e.claim!, at: Date.now() - PURGE_CLAIM_DEAD_MS - 1 } },
    );
    const second = await claimPurgeEntry(key(SIDs[0]!));
    expect(second?.operationId).toBe(first!.operationId);
  });

  it("a live holder's claim expires only past the staleness cap", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await claimPurgeEntry(key(SIDs[0]!));
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) => e && { ...e, claim: { ...e.claim!, at: Date.now() - PURGE_CLAIM_STALE_MS - 1 } },
    );
    expect(await claimPurgeEntry(key(SIDs[0]!))).toBeDefined();
  });

  it("a hub restart mid-relay: the sweep settles only an ABANDONED settled claim", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await markPurgeTombstonesApplied([key(SIDs[0]!)]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    // The bridge recorded `completed`; the dispatching hub is still ALIVE
    // (young claim) — the sweep must leave the outcome for the dispatcher's
    // own consume, or the request would see its completion vanish.
    await recordPurgeDisposition(key(SIDs[0]!), claim!.token, "completed");
    expect(await consumeSettledPurgeEntries()).toBe(0);
    expect(readPurgeEntry(key(SIDs[0]!))?.disposition).toBeDefined();
    // The dispatcher died mid-relay: past the dead grace the claim is
    // abandoned and the sweep settles the recorded outcome.
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) =>
        e && {
          ...e,
          claim: { ...e.claim!, pid: DEAD_PID, at: Date.now() - PURGE_CLAIM_DEAD_MS - 1 },
        },
    );
    expect(await consumeSettledPurgeEntries()).toBe(1);
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    // A second sweep is a no-op.
    expect(await consumeSettledPurgeEntries()).toBe(0);
  });
});

describe("purge queue store — deletion generations (item 8)", () => {
  it("bump-before-read: generations move monotonically and default to 0", async () => {
    expect(await readDeletionGeneration("sid_new")).toBe(0);
    await bumpDeletionGenerations(["sid_new"]);
    await bumpDeletionGenerations(["sid_new", "sid_other"]);
    expect(await readDeletionGeneration("sid_new")).toBe(2);
    expect(await readDeletionGeneration("sid_other")).toBe(1);
  });

  it("a failed bump is fail-closed (the caller must skip the tombstone flip)", async () => {
    // Simulate a disk failure by occupying the store's parent with a file so
    // mkdir/rename fail — the lock and the write both fail closed.
    const { rmSync, writeFileSync } = await import("node:fs");
    const v2 = zcodeV2DirForTest();
    rmSync(v2, { recursive: true, force: true });
    writeFileSync(v2, "not a directory");
    try {
      expect(await bumpDeletionGenerations(["sid_x"])).toBe(false);
      expect(
        await recordPurgeIntents([{ workspacePath: WS, sid: "sid_x", armed: true }]),
      ).toBeUndefined();
    } finally {
      rmSync(v2, { force: true });
      resetPurgeQueueForTest();
    }
  });
});

describe("purge queue store — write-ahead recovery phase (item 1)", () => {
  it("markPurgeTombstonesApplied completes the phase; the drain filter sees it", async () => {
    await recordPurgeIntents(SIDs.map((sid) => ({ workspacePath: WS, sid, armed: true })));
    // Before the tombstones commit, the entries are not dispatchable.
    expect(pendingPurgeEntries()).toEqual([]);
    expect(await markPurgeTombstonesApplied([key(SIDs[0]!), key(SIDs[1]!)])).toBe(true);
    expect(
      pendingPurgeEntries()
        .map((e) => e.sid)
        .sort(),
    ).toEqual([SIDs[0], SIDs[1]]);
    expect(readPurgeEntry(key(SIDs[2]!))?.tombstoneApplied).toBeUndefined();
  });
});

describe("purge queue store — TTL retirement (expiry, item 3)", () => {
  it("expired unclaimed entries are removed; claimed entries are left to reclaim rules", async () => {
    await recordPurgeIntents(SIDs.map((sid) => ({ workspacePath: WS, sid, armed: true })));
    await claimPurgeEntry(key(SIDs[2]!));
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) => e && { ...e, requestedAt: Date.now() - PURGE_ENTRY_TTL_MS - 1 },
    );
    await withPurgeEntry(
      key(SIDs[2]!),
      (e) => e && { ...e, requestedAt: Date.now() - PURGE_ENTRY_TTL_MS - 1 },
    );
    expect(await expirePurgeEntries()).toBe(1);
    expect(readPurgeEntry(key(SIDs[0]!))).toBeUndefined();
    expect(readPurgeEntry(key(SIDs[2]!))).toBeDefined(); // claimed — reclaim, not TTL
  });

  it("a future-dated entry never ages out mid-wait", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await withPurgeEntry(
      key(SIDs[0]!),
      (e) => e && { ...e, updatedAt: Date.now() - PURGE_ENTRY_TTL_MS - 1 },
    );
    expect(await expirePurgeEntries()).toBe(0);
    expect(readPurgeEntry(key(SIDs[0]!))).toBeDefined();
  });
});

describe("purge queue store — reconcile wait clearing", () => {
  it("clearPurgeReconcileWait is fenced and makes the entry immediately eligible", async () => {
    await recordPurgeIntents([{ workspacePath: WS, sid: SIDs[0]!, armed: true }]);
    await markPurgeTombstonesApplied([key(SIDs[0]!)]);
    const claim = await claimPurgeEntry(key(SIDs[0]!));
    // The entry is unconfirmed (set on the previous settle); the dispatcher
    // still holds the claim when a reconcile answers executeReady.
    await withPurgeEntry(key(SIDs[0]!), (e) => e && { ...e, awaitingReconcile: true });
    expect(readPurgeEntry(key(SIDs[0]!))?.awaitingReconcile).toBe(true);
    expect(await clearPurgeReconcileWait(key(SIDs[0]!), "wrong-token")).toBe(false);
    expect(readPurgeEntry(key(SIDs[0]!))?.awaitingReconcile).toBe(true);
    expect(await clearPurgeReconcileWait(key(SIDs[0]!), claim!.token)).toBe(true);
    const entry = readPurgeEntry(key(SIDs[0]!));
    expect(entry?.awaitingReconcile).toBeUndefined();
    expect(entry!.nextEligibleAt).toBeLessThanOrEqual(Date.now());
    // The claim is RELEASED for the informed re-claim (executeReady is a
    // fenced transition — leaving the claim held would strand the intent
    // behind a claimPurgeEntry refusal).
    expect(entry?.claim).toBeUndefined();
    // The durable operation identity survives the release — the re-claim
    // re-arms execution under the SAME identity (upstream dedup).
    expect(entry?.operationId).toBe(claim!.operationId);
  });
});
