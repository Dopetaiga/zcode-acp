/**
 * Durable purge queue — proposal 0005: purge completion for workspaces whose
 * bridge is offline.
 *
 * When a project purge cannot reach a serve bridge (incubation AND relay both
 * fail), the tombstones hide the sessions but the bytes persist and nothing
 * ever retries. This store records the purge INTENT durably so a later drain —
 * triggered when a bridge for the workspace next exists — can complete it.
 *
 * Store: `~/.zcode/v2/acp-purge-queue.json`, shared by the hub AND every
 * bridge process (the bridge executes queued purges and records their
 * dispositions; the hub schedules and enqueues). Same discipline as the
 * lazy-alias / quota-resume stores, tightened per proposal 0005 item 3:
 *
 *  - writes go through temp + rename, never a torn whole-file write;
 *  - read-modify-write MERGES unknown keys (a sibling writer's entries
 *    survive every write — merge-at-write, not snapshot-replace);
 *  - ALL mutations (intent insert, claim, disposition, expiry, generation
 *    bump) serialize on the SAME cross-process file lock the quota store
 *    uses (src/settings/file-lock.ts). Atomic rename does NOT make
 *    read-merge-write atomic across writers;
 *  - claims FAIL CLOSED: a claim whose store write does not persist is not
 *    granted (the single-flight guarantee must not hinge on a failed disk
 *    write).
 *
 * State machine per (workspace, sid) entry:
 *
 *   pending(tombstone unapplied)     — intent recorded, tombstone not yet
 *                                      written (write-ahead phase); recovery
 *                                      applies the tombstone, never the purge
 *   pending                          — tombstone stands, waiting to drain
 *   claimed {token, operationId}     — a hub/relay attempt owns it
 *   disposition recorded             — settled outcome of the current claim
 *   awaitingReconcile                — last outcome was `unconfirmed`: the
 *                                      next dispatch is a READ-ONLY
 *                                      reconciliation, never a blind retry
 *
 * terminal dispositions (completed / terminal) REMOVE the entry; retryable
 * ones (blocked / unavailable / incomplete) back off via nextEligibleAt and
 * burn the entry's own attempts budget — a blocked SID never consumes its
 * siblings' budget (per-entry granularity, item 4).
 *
 * Deletion generations (item 8): `generations[sid]` bumps on every tombstone
 * REVIVAL (reopen/revival path in src/tasks-index.ts). Queued intents record
 * the generation they were created against; the executing bridge rejects a
 * stale one — an old intent can never delete a reopened conversation. The
 * bump deliberately happens BEFORE the tombstone flip (fail-safe: a crash
 * between the two leaves a bumped generation and a standing tombstone — a
 * valid intent may be rejected — never a revived session purged).
 */

import { randomUUID } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import process from "node:process";

import { withFileLock } from "../settings/file-lock.js";
import { warn, zcodeHomeDir } from "../utils.js";

/** Machine-readable purge dispositions, carried end to end (item 5). */
export type PurgeDisposition =
  "completed" | "incomplete" | "blocked" | "unavailable" | "unconfirmed" | "terminal";

export interface PurgeDispositionRecord {
  outcome: PurgeDisposition;
  reason?: string;
  /** The claim this disposition settles (fencing: first-wins per claim). */
  operationId: string;
  /** The intent generation the settled dispatch was bound to (item 8). */
  generation?: number;
  at: number;
}

/** One queued purge intent, per (workspace, sid) — item 4 granularity. */
export interface PurgeQueueEntry {
  workspacePath: string;
  sid: string;
  /** Deletion generation the intent was created against (item 8). */
  generation: number;
  /** Epoch ms of the (latest) request — renewed on re-request, TTL base. */
  requestedAt: number;
  scheduledAt: number;
  updatedAt: number;
  /**
   * Bounded retry budget: dispatch attempts AND reconcile rounds. Counted at
   * claim time; the cap retires the entry (item 4: one blocked SID must never
   * consume its siblings' budget — budgets are strictly per entry).
   */
  attempts: number;
  /** Earliest next drain dispatch / reconcile (backoff, item 5). */
  nextEligibleAt: number;
  lastError?: string;
  /**
   * Write-ahead phase (item 1): false until the tombstone this intent was
   * recorded ahead of actually committed. Recovery completes it (applies the
   * tombstone); the drain never dispatches a destructive act for an intent
   * whose tombstone is still unapplied.
   */
  tombstoneApplied?: boolean;
  /**
   * Arming verdict at enqueue (item 12). Informational — the executing
   * bridge re-checks `hardDeleteArmed()` at drain and a 403 there is
   * TERMINAL. The v1 guarantee is deliberately narrowed: "purge executes
   * only if the executing bridge is armed NOW", never "the enqueuer's
   * authorization is durable" (a disable→re-enable cycle while no bridge was
   * online is undetectable from a drain-time boolean).
   */
  armed?: boolean;
  /**
   * In-flight execution claim (item 9): lock-acquired, ownership token plus
   * the DURABLE operation identity the bridge passes to the upstream v4
   * execute (upstream dedups by it — a reclaim re-dispatch reuses the SAME
   * id, so even a double dispatch cannot double-destroy).
   */
  claim?: { token: string; operationId: string; pid: number; at: number };
  /**
   * The intent's durable operation identity, kept BEYOND the claim that used
   * it: consuming a claim must not drop the only persisted copy, or the next
   * dispatch would execute under a fresh id and upstream's dedup could no
   * longer recognize a possible earlier execution of the same intent.
   */
  operationId?: string;
  /**
   * Settled outcome of the current claim, recorded by the executing bridge
   * inside its critical section (survives a hub death) or by the hub from
   * the relay answer. Fenced by token; first-wins per claim.
   */
  disposition?: PurgeDispositionRecord;
  /**
   * The last outcome was `unconfirmed` (unknown — a possible dispatch lost
   * its reply): the next dispatch RECONCILES read-only and never blind-retries
   * (items 5 + 10).
   */
  awaitingReconcile?: boolean;
}

interface PurgeStore {
  version: 1;
  entries: Record<string, PurgeQueueEntry>;
  generations: Record<string, number>;
  /**
   * Internal carry-through (never part of the in-memory decision surface):
   * raw records that failed validation are preserved VERBATIM across writes,
   * so one malformed entry can neither be silently dropped nor amplified by
   * a sibling's healthy write.
   */
  preserved?: Record<string, unknown>;
}

export const PURGE_QUEUE_FILENAME = "acp-purge-queue.json";

function storePath(): string {
  return path.join(zcodeHomeDir(), "v2", PURGE_QUEUE_FILENAME);
}

/** Entry key: NUL-separated (same canonical trick as the incubation map). */
export function purgeEntryKey(workspacePath: string, sid: string): string {
  return `${workspacePath}\u0000${sid}`;
}

function keyToParts(key: string): { workspacePath: string; sid: string } | undefined {
  const nul = key.indexOf("\u0000");
  if (nul <= 0 || nul === key.length - 1) return undefined;
  return { workspacePath: key.slice(0, nul), sid: key.slice(nul + 1) };
}

// ---------- raw (already-locked) store access ----------

function emptyStore(): PurgeStore {
  return { version: 1, entries: {}, generations: {} };
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

/** Validate one stored entry; malformed records are DROPPED, not repaired. */
function parseEntry(key: string, value: unknown): PurgeQueueEntry | undefined {
  const parts = keyToParts(key);
  const rec = asRecord(value);
  if (!parts || !rec) return undefined;
  const {
    workspacePath,
    generation,
    requestedAt,
    scheduledAt,
    updatedAt,
    attempts,
    nextEligibleAt,
  } = rec as Partial<PurgeQueueEntry>;
  if (typeof workspacePath !== "string" || !workspacePath) return undefined;
  if (parts.sid !== rec["sid"]) return undefined;
  if (
    typeof generation !== "number" ||
    typeof requestedAt !== "number" ||
    typeof scheduledAt !== "number" ||
    typeof updatedAt !== "number" ||
    typeof attempts !== "number" ||
    typeof nextEligibleAt !== "number"
  ) {
    return undefined;
  }
  const claim = asRecord(rec["claim"]);
  const claimValid =
    claim !== undefined &&
    typeof claim["token"] === "string" &&
    typeof claim["operationId"] === "string" &&
    typeof claim["pid"] === "number" &&
    typeof claim["at"] === "number";
  const disposition = asRecord(rec["disposition"]);
  const dispositionValid =
    disposition !== undefined &&
    typeof disposition["outcome"] === "string" &&
    typeof disposition["operationId"] === "string" &&
    typeof disposition["at"] === "number";
  return {
    workspacePath,
    sid: parts.sid,
    generation,
    requestedAt,
    scheduledAt,
    updatedAt,
    attempts,
    nextEligibleAt,
    ...(typeof rec["lastError"] === "string" ? { lastError: rec["lastError"] } : {}),
    ...(rec["tombstoneApplied"] === true ? { tombstoneApplied: true } : {}),
    ...(rec["armed"] === true ? { armed: true } : {}),
    ...(claimValid
      ? {
          claim: {
            token: claim!["token"] as string,
            operationId: claim!["operationId"] as string,
            pid: claim!["pid"] as number,
            at: claim!["at"] as number,
          },
        }
      : {}),
    ...(dispositionValid
      ? {
          disposition: {
            outcome: disposition!["outcome"] as PurgeDisposition,
            ...(typeof disposition!["reason"] === "string"
              ? { reason: disposition!["reason"] as string }
              : {}),
            operationId: disposition!["operationId"] as string,
            ...(typeof disposition!["generation"] === "number"
              ? { generation: disposition!["generation"] as number }
              : {}),
            at: disposition!["at"] as number,
          },
        }
      : {}),
    ...(typeof rec["operationId"] === "string" && rec["operationId"]
      ? { operationId: rec["operationId"] as string }
      : {}),
    ...(rec["awaitingReconcile"] === true ? { awaitingReconcile: true } : {}),
  };
}

/**
 * Own-property-safe generation read: a raw sid is the JSON key here, and a
 * plain object's inherited names ("constructor", "toString", …) would
 * otherwise answer a lookup for an ALLOWED session id with a function —
 * silently corrupting generation comparisons and serialization.
 */
function generationOf(generations: Record<string, number>, sid: string): number {
  if (!Object.prototype.hasOwnProperty.call(generations, sid)) return 0;
  const gen = generations[sid];
  return typeof gen === "number" && Number.isFinite(gen) ? gen : 0;
}

/** Locked-context generation read (the bridge's execute critical section). */
export function purgeGenerationOf(store: PurgeStore, sid: string): number {
  return generationOf(store.generations, sid);
}

/**
 * Read + validate the shared store. Two failure classes are deliberately
 * different (fail closed, item 3):
 *
 *  - the file is ABSENT → a genuinely empty store (first run);
 *  - the file exists but cannot be parsed/validated → THROW. A mutation
 *    that cannot trust the existing state must NOT proceed — a healthy
 *    write over a misread would silently destroy pending intents, claims
 *    and revival generations. Observers use readStoreLenient below.
 *
 * Individual entries that fail validation are PRESERVED verbatim
 * (`store.preserved`) — excluded from every decision surface but re-persisted
 * by the next write, so one malformed record is neither silently dropped nor
 * amplified.
 */
function readStoreRaw(): PurgeStore {
  const p = storePath();
  if (!existsSync(p)) return emptyStore();
  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(p, "utf8"));
  } catch (e) {
    throw new Error(
      `purge-queue store unreadable (failing closed): ${e instanceof Error ? e.message : String(e)}`,
    );
  }
  const rec = asRecord(parsed);
  if (!rec) {
    throw new Error("purge-queue store unreadable (failing closed): not a JSON object");
  }
  const entriesRec = asRecord(rec["entries"]) ?? {};
  const generationsRec = asRecord(rec["generations"]) ?? {};
  const store = emptyStore();
  for (const [key, value] of Object.entries(entriesRec)) {
    const entry = parseEntry(key, value);
    if (entry) store.entries[key] = entry;
    else if (asRecord(value) || typeof value === "object") {
      store.preserved = store.preserved ?? {};
      store.preserved[key] = value;
      warn(`purge-queue: entry ${key.slice(-24)} failed validation — preserved verbatim`);
    }
  }
  for (const [sid, gen] of Object.entries(generationsRec)) {
    if (typeof gen === "number" && Number.isFinite(gen) && sid) store.generations[sid] = gen;
  }
  return store;
}

/** Observation-only read: corruption degrades to an EMPTY view with a warn. */
function readStoreLenient(): PurgeStore {
  try {
    return readStoreRaw();
  } catch (e) {
    warn(e instanceof Error ? e.message : String(e));
    return emptyStore();
  }
}

/**
 * Persist the whole store (temp + rename). The caller MERGES into a freshly
 * read table, so unknown sibling keys survive; a failed write returns false
 * and every caller treats its mutation as NOT HAPPENED (fail closed).
 * Validation-failed raw records (`store.preserved`) ride along verbatim.
 */
function writeStoreRaw(store: PurgeStore): boolean {
  try {
    const p = storePath();
    mkdirSync(path.dirname(p), { recursive: true });
    const tmp = `${p}.tmp-${process.pid}-${Date.now()}`;
    const payload = {
      version: store.version,
      entries: { ...store.entries, ...(store.preserved ?? {}) },
      generations: store.generations,
    };
    writeFileSync(tmp, JSON.stringify(payload, null, 2));
    renameSync(tmp, p);
    return true;
  } catch (e) {
    warn(`purge-queue: store write failed (${e instanceof Error ? e.message : String(e)})`);
    return false;
  }
}

/** How long a store mutation waits for the cross-process file lock. */
export const PURGE_STORE_LOCK_MAX_WAIT_MS = 3000;

/**
 * Run `fn` with raw (unlocked) read/write access while HOLDING the store's
 * file lock. The one escape hatch for callers whose critical section spans
 * more than a store mutation — the bridge's queued-purge execute holds the
 * lock across generation re-check → deletionExecute → disposition record so
 * a tombstone revival (generation bump) can only linearize before the check
 * or after the execute (item 8's serialization). Everything else goes
 * through the locked helpers below.
 *
 * `fn` must not itself take the store lock (deadlock). A failed write inside
 * `fn` is the caller's to handle (fail closed).
 */
export async function runInPurgeQueueLock<T>(
  fn: (ctx: { read: () => PurgeStore; write: (store: PurgeStore) => boolean }) => Promise<T> | T,
  opts: { lockMaxWaitMs?: number } = {},
): Promise<T | undefined> {
  try {
    return await withFileLock(
      storePath(),
      async () =>
        fn({
          read: readStoreRaw,
          write: writeStoreRaw,
        }),
      { lockMaxWaitMs: opts.lockMaxWaitMs ?? PURGE_STORE_LOCK_MAX_WAIT_MS },
    );
  } catch (e) {
    warn(`purge-queue: store lock failed (${e instanceof Error ? e.message : String(e)})`);
    return undefined;
  }
}

/**
 * Locked read-modify-write of ONE entry. `mutate` receives the current entry
 * (or undefined) and returns the next entry, `null` to remove it, or
 * undefined for a no-op. The mutation is persisted ONLY when the write
 * sticks; the returned entry is what actually landed on disk.
 */
export async function withPurgeEntry(
  key: string,
  mutate: (entry: PurgeQueueEntry | undefined) => PurgeQueueEntry | null | undefined,
): Promise<PurgeQueueEntry | undefined> {
  return runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const next = mutate(store.entries[key]);
    if (next === undefined) return store.entries[key];
    if (next === null) {
      if (!store.entries[key]) return undefined;
      delete store.entries[key];
    } else {
      next.updatedAt = Date.now();
      store.entries[key] = next;
    }
    return write(store) ? (next ?? undefined) : undefined;
  });
}

// ---------- enqueue (item 1 + 4: intent-first write-ahead, merge-on-rerequest) ----------

export interface PurgeIntentInput {
  workspacePath: string;
  sid: string;
  /** Arming verdict at enqueue (item 12) — always true past the 403 gate. */
  armed: boolean;
}

export interface RecordPurgeIntentsResult {
  /** Keys whose intent now stands durably (fresh insert OR merge). */
  recorded: string[];
  /** Keys merged while an active claim holds the entry (never replaced). */
  mergedInFlight: string[];
}

/**
 * Record (or merge) purge intents — BEFORE any tombstone is applied
 * (write-ahead, item 1). A re-request MERGES (item 4): it renews the TTL
 * (requestedAt), refreshes the recorded generation to the CURRENT one (the
 * re-request re-authorizes now — after a revival the old generation is gone
 * for good) and re-arms the write-ahead phase, but NEVER resets execution
 * state: attempts, awaitingReconcile and a live claim all survive.
 *
 * The tombstoneApplied flag resets to false on every (re)record: the
 * tombstone application that follows this call re-arms the write-ahead
 * window (a crash between the two is exactly the phase recovery completes).
 */
export async function recordPurgeIntents(
  inputs: PurgeIntentInput[],
): Promise<RecordPurgeIntentsResult | undefined> {
  if (inputs.length === 0) return { recorded: [], mergedInFlight: [] };
  return runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const now = Date.now();
    const result: RecordPurgeIntentsResult = { recorded: [], mergedInFlight: [] };
    for (const input of inputs) {
      const key = purgeEntryKey(input.workspacePath, input.sid);
      const existing = store.entries[key];
      const generation = generationOf(store.generations, input.sid);
      if (existing) {
        const merged: PurgeQueueEntry = {
          ...existing,
          generation,
          requestedAt: now,
          armed: input.armed,
          tombstoneApplied: false,
          updatedAt: now,
          // The durable operation identity is the INTENT's, not the claim's:
          // it survives claim consumption so upstream's execute dedup keeps
          // covering every re-dispatch of this same intent.
          operationId: existing.operationId ?? existing.claim?.operationId ?? randomUUID(),
        };
        if (existing.claim) result.mergedInFlight.push(key);
        else result.recorded.push(key);
        store.entries[key] = merged;
        continue;
      }
      store.entries[key] = {
        workspacePath: input.workspacePath,
        sid: input.sid,
        generation,
        requestedAt: now,
        scheduledAt: now,
        updatedAt: now,
        attempts: 0,
        nextEligibleAt: now,
        armed: input.armed,
        operationId: randomUUID(),
      };
      result.recorded.push(key);
    }
    return write(store) ? result : undefined;
  });
}

/** Mark intents' write-ahead phase complete (the tombstones committed). */
export async function markPurgeTombstonesApplied(keys: string[]): Promise<boolean> {
  if (keys.length === 0) return true;
  const marked = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    let touched = false;
    for (const key of keys) {
      const entry = store.entries[key];
      if (entry && entry.tombstoneApplied !== true) {
        entry.tombstoneApplied = true;
        entry.updatedAt = Date.now();
        touched = true;
      }
    }
    return touched ? write(store) : true;
  });
  return marked ?? false;
}

// ---------- deletion generations (item 8) ----------

/** Current deletion generation of a session (0 when never revived). */
export async function readDeletionGeneration(sid: string): Promise<number> {
  return (await runInPurgeQueueLock(({ read }) => generationOf(read().generations, sid))) ?? 0;
}

/**
 * Bump the deletion generation of each session — the tombstone-REVIVAL
 * signal (item 8). Callers (src/tasks-index.ts reviveTombstonesOnActivity)
 * MUST bump BEFORE flipping the tombstone and MUST skip the flip when this
 * returns false: flipped-without-bumped would let a stale intent purge a
 * reopened conversation, while bumped-without-flipped merely rejects a
 * valid intent (fail-safe).
 *
 * The revival path should prefer bumpDeletionGenerationsForRevival below:
 * bump and flip must be ONE critical section (a fresh intent recording
 * between the two would capture the post-bump generation and later purge
 * the reopened session).
 */
export async function bumpDeletionGenerations(sids: string[]): Promise<boolean> {
  const ids = [...new Set(sids)].filter((s) => typeof s === "string" && s);
  if (ids.length === 0) return true;
  const bumped = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    bumpGenerationsInStore(store, ids);
    return write(store);
  });
  return bumped ?? false;
}

/**
 * Bump generations on a LOCKED store snapshot — the in-lock primitive for
 * `runInPurgeQueueLock` callers whose critical section spans the bump AND
 * the flip (reviveTombstonesOnActivity). Mutates `store.generations` in
 * place; the caller persists via the lock ctx's `write`. NOT for unlocked
 * use — every other mutation goes through the locked helpers.
 */
export function bumpGenerationsInStore(store: PurgeStore, sids: string[]): void {
  for (const sid of sids) {
    store.generations[sid] = generationOf(store.generations, sid) + 1;
  }
}

// ---------- claims with fencing (item 9) ----------

/** Reclaim a claim whose holder pid is provably dead after this long. */
export const PURGE_CLAIM_DEAD_MS = 60_000;
/** Reclaim a claim held longer than this even when the pid looks alive. */
export const PURGE_CLAIM_STALE_MS = 10 * 60_000;

/** `process.kill(pid, 0)` liveness probe; EPERM means the process exists. */
function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException)?.code !== "ESRCH";
  }
}

/**
 * Is the claim's DISPATCHER provably gone? (dead pid past a grace, or a
 * live-looking pid past the staleness cap; the execute RPC's own timeout
 * bounds the real hold). Only an abandoned claim may be force-reclaimed —
 * a LIVE dispatcher settles its own claim through consumePurgeDisposition.
 */
function claimAbandoned(entry: PurgeQueueEntry, now: number): boolean {
  const claim = entry.claim;
  if (!claim) return true;
  const age = now - claim.at;
  if (age > PURGE_CLAIM_STALE_MS) return true;
  return age > PURGE_CLAIM_DEAD_MS && !isProcessAlive(claim.pid);
}

/**
 * Is an existing claim settled enough to reclaim? Only once the previous
 * execute is KNOWN to have settled — a disposition was recorded — or the
 * holder is provably gone. A reclaim re-dispatch reuses the SAME durable
 * operationId, so upstream's execution dedup remains the last-resort
 * double-execution guard.
 */
function claimReclaimable(entry: PurgeQueueEntry, now: number): boolean {
  const claim = entry.claim;
  if (!claim) return true;
  if (entry.disposition && entry.disposition.operationId === claim.operationId) return true;
  return claimAbandoned(entry, now);
}

export interface PurgeClaim {
  token: string;
  operationId: string;
  /** The intent's deletion generation at claim time (dispatch binding). */
  generation: number;
}

/**
 * The ONE disposition post-processing step, shared by the dispatcher's
 * consume, the abandoned-claim sweep and the claim-time settle: completed /
 * terminal retire the entry; unconfirmed arms the reconcile-first wait;
 * blocked / unavailable / incomplete back off by the entry's OWN attempt
 * count (a blocked SID never consumes its siblings' budget, item 4).
 *
 * Uncertainty is cleared ONLY by positive evidence (completed) or a terminal
 * decision — blocked/unavailable from an inconclusive round never un-arm a
 * reconcile-first wait. The durable operationId is preserved across the
 * claim release (upstream's dedup must keep covering this intent). A
 * TERMINAL verdict bound to an OLDER generation never deletes the entry:
 * a re-request may have re-authorized it at the current generation after
 * that outcome was recorded (item 8's binding beats the stale verdict).
 */
function settleEntry(
  store: PurgeStore,
  key: string,
  entry: PurgeQueueEntry,
  disposition: PurgeDispositionRecord,
  settledBy?: string,
): boolean {
  const staleVerdict =
    disposition.outcome === "terminal" &&
    disposition.generation !== undefined &&
    disposition.generation !== entry.generation;
  const removed =
    disposition.outcome === "completed" || (disposition.outcome === "terminal" && !staleVerdict);
  warn(
    `purge-queue: ${entry.sid.slice(0, 8)} → ${disposition.outcome}` +
      (disposition.reason ? ` (${disposition.reason})` : "") +
      (settledBy ? ` (${settledBy})` : "") +
      (removed
        ? " — entry retired"
        : staleVerdict
          ? " — stale verdict on a newer intent"
          : " — retry scheduled"),
  );
  if (removed) {
    delete store.entries[key];
    return true;
  }
  const next: PurgeQueueEntry = {
    ...entry,
    nextEligibleAt:
      disposition.outcome === "unconfirmed"
        ? Date.now() + PURGE_RECONCILE_DELAY_MS
        : staleVerdict
          ? Date.now() // the newer intent is dispatchable at once
          : Date.now() + purgeBackoffMs(entry.attempts),
    lastError: disposition.reason ?? disposition.outcome,
    operationId: entry.operationId ?? disposition.operationId,
    updatedAt: Date.now(),
  };
  // Uncertainty survives every inconclusive outcome (blocked / unavailable /
  // incomplete / a stale verdict): only positive evidence or a terminal
  // decision clears it — and both retire the entry above. `unconfirmed`
  // re-arms it.
  if (disposition.outcome === "unconfirmed") next.awaitingReconcile = true;
  delete next.claim;
  delete next.disposition;
  store.entries[key] = next;
  return false;
}

/**
 * Claim one entry for dispatch — the SAME claim mechanism guards immediate
 * (request-relay) and queued (drain) executions (item 9). Fail closed: the
 * claim exists only when its store write persisted. Burns one attempt
 * (dispatch or reconcile round alike); the attempts cap retires the entry
 * only when no attempt is in flight (a live sixth claim is never deleted
 * under a competitor's feet).
 *
 * A claim that already carries a recorded disposition is CONSUMED, not
 * re-dispatched: the known outcome retires / backs off the entry and the
 * claim returns undefined — the next trigger re-selects from the settled
 * state instead of discarding evidence with a blind retry.
 *
 * Force-reclaiming an ABANDONED claim with NO recorded disposition arms
 * reconcile-first: the dead dispatcher may have already executed, and only a
 * read-only reconciliation (never a blind retry) may follow it.
 *
 * Returns undefined when: the entry is missing, an existing claim is not yet
 * reclaimable (in flight elsewhere), a known outcome was consumed, the
 * attempts cap retired the entry, or the store write failed.
 */
export async function claimPurgeEntry(key: string): Promise<PurgeClaim | undefined> {
  return runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const entry = store.entries[key];
    if (!entry) return undefined;
    const now = Date.now();
    if (!claimReclaimable(entry, now)) return undefined;
    // A known outcome is CONSUMED, never discarded: the claim yields so the
    // settle's post-processing (retire / reconcile wait / backoff) lands.
    if (entry.disposition && entry.disposition.operationId === entry.claim?.operationId) {
      settleEntry(store, key, entry, entry.disposition, "settled before re-dispatch");
      write(store);
      return undefined;
    }
    if (entry.attempts >= MAX_PURGE_ATTEMPTS) {
      delete store.entries[key];
      warn(
        `purge-queue: entry ${entry.sid.slice(0, 8)} gave up after ${MAX_PURGE_ATTEMPTS} attempts` +
          (entry.lastError ? ` (last: ${entry.lastError})` : ""),
      );
      write(store);
      return undefined;
    }
    const abandonedUnsettled = entry.claim !== undefined && claimAbandoned(entry, now);
    const operationId = entry.claim?.operationId ?? entry.operationId ?? randomUUID();
    const claim: PurgeClaim = {
      token: randomUUID(),
      // Durable operation identity: RECLAIMED claims keep the previous
      // operationId so the upstream v4 execute dedups a possible earlier
      // execution of the same intent (item 9).
      operationId,
      generation: entry.generation,
    };
    const next: PurgeQueueEntry = {
      ...entry,
      attempts: entry.attempts + 1,
      claim: { token: claim.token, operationId: claim.operationId, pid: process.pid, at: now },
      operationId,
      updatedAt: now,
    };
    if (abandonedUnsettled) {
      // The previous dispatcher died without a verdict: its execute may have
      // run. Reconcile first (items 9 + 10) — never a blind re-execution.
      next.awaitingReconcile = true;
      warn(
        `purge-queue: ${entry.sid.slice(0, 8)} claim abandoned (no verdict) — re-dispatch reconciles first`,
      );
    }
    delete next.disposition;
    store.entries[key] = next;
    return write(store) ? claim : undefined;
  });
}

/**
 * Record the settled outcome of a claim — fenced by the claim token, first
 * disposition per claim wins. The executing bridge records inside its
 * critical section (the record survives a hub death: the "operation identity
 * proven settled" half of item 9's reclaim rule); the hub records what its
 * relay observed. A write that does not persist leaves the claim standing —
 * fail closed, the reclaim rules cover it.
 */
export async function recordPurgeDisposition(
  key: string,
  token: string,
  outcome: PurgeDisposition,
  reason?: string,
  operationId?: string,
  generation?: number,
): Promise<boolean> {
  const recorded = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const entry = store.entries[key];
    if (!entry || entry.claim?.token !== token) return false;
    if (entry.disposition) return true; // first-wins per claim
    entry.disposition = {
      outcome,
      ...(reason !== undefined ? { reason } : {}),
      operationId: operationId ?? entry.claim.operationId,
      ...(generation !== undefined ? { generation } : {}),
      at: Date.now(),
    };
    entry.updatedAt = Date.now();
    return write(store);
  });
  return recorded ?? false;
}

export interface ConsumedPurgeDisposition {
  outcome: PurgeDisposition;
  reason?: string;
  /** True when the disposition removed the entry (completed / terminal). */
  removed: boolean;
}

/**
 * Record AND consume a disposition in one locked step (the dispatcher's
 * path). Fenced by the claim token; first-wins per claim against a
 * disposition the executing bridge already recorded inside its critical
 * section (the bridge's ground truth beats a transport-level guess). The
 * post-processing follows the disposition table: completed / terminal remove
 * the entry; unconfirmed arms the reconcile-first wait; blocked / unavailable
 * / incomplete back off by the entry's OWN attempt count (a blocked SID never
 * consumes its siblings' budget, item 4).
 */
export async function consumePurgeDisposition(
  key: string,
  token: string,
  outcome: PurgeDisposition,
  reason?: string,
  generation?: number,
): Promise<ConsumedPurgeDisposition | undefined> {
  return runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const entry = store.entries[key];
    if (!entry || entry.claim?.token !== token) return undefined;
    if (!entry.disposition) {
      entry.disposition = {
        outcome,
        ...(reason !== undefined ? { reason } : {}),
        operationId: entry.claim.operationId,
        ...(generation !== undefined ? { generation } : {}),
        at: Date.now(),
      };
    }
    // First-wins per claim: a disposition the executing bridge already
    // recorded inside its critical section is the ground truth — this
    // call only CONSUMES it (the post-processing is shared with the
    // abandoned-claim sweep so both paths can never drift).
    const disposition = entry.disposition;
    const removed = settleEntry(store, key, entry, disposition);
    return write(store)
      ? {
          outcome: disposition.outcome,
          ...(disposition.reason !== undefined ? { reason: disposition.reason } : {}),
          removed,
        }
      : undefined;
  });
}

/**
 * Consume the settle evidence left behind by ABANDONED dispatchers (hub
 * restart mid-relay; the executing bridge records inside its critical
 * section, so the outcome is known even when the hub that dispatched it
 * never got the answer). A LIVE dispatcher's settled claim is left for its
 * own consume — sweeping it would race the request's reply path and misreport
 * a completed purge as still queued.
 */
export async function consumeSettledPurgeEntries(): Promise<number> {
  const consumed = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const now = Date.now();
    const settled = Object.entries(store.entries).filter(
      ([, entry]) => entry.claim && entry.disposition && claimAbandoned(entry, now),
    );
    for (const [key] of settled) {
      const entry = store.entries[key]!;
      settleEntry(store, key, entry, entry.disposition!, "settled by a previous dispatcher");
    }
    if (settled.length === 0) return 0;
    return write(store) ? settled.length : 0;
  });
  return consumed ?? 0;
}

/**
 * Clear the reconcile-first wait after a reconciliation proved the data is
 * still present (the earlier execute did NOT complete): the retry is
 * INFORMED, not blind (items 5 + 10). Fenced by the claim token; the wait
 * AND the claim release together — the dispatcher's next round re-claims the
 * entry at once (a claim left held would strand the informed execute behind
 * a selector that cannot see it and a claim call that cannot take it). The
 * durable operationId survives so upstream's dedup still covers the first
 * (unconfirmed) execution.
 */
export async function clearPurgeReconcileWait(key: string, token: string): Promise<boolean> {
  const cleared = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const entry = store.entries[key];
    if (!entry || entry.claim?.token !== token) return false;
    const next: PurgeQueueEntry = {
      ...entry,
      nextEligibleAt: Date.now(),
      operationId: entry.operationId ?? entry.claim.operationId,
      updatedAt: Date.now(),
    };
    delete next.awaitingReconcile;
    delete next.claim;
    store.entries[key] = next;
    return write(store);
  });
  return cleared ?? false;
}

// ---------- bounded policy (items 4 + 5 + 11) ----------

/** Attempts (dispatches + reconcile rounds) before an entry gives up. */
export const MAX_PURGE_ATTEMPTS = 6;

/** Queued intents expire after this long unclaimed (requestedAt base). */
export const PURGE_ENTRY_TTL_MS = 30 * 24 * 60 * 60_000;

/** Backoff ladder for retryable dispositions (blocked/unavailable/incomplete). */
export function purgeBackoffMs(attempt: number, baseMs = 60_000, capMs = 30 * 60_000): number {
  const raw = baseMs * 2 ** Math.max(0, attempt - 1);
  return Math.min(raw, capMs);
}

/** Wait before the FIRST reconcile pass of an unconfirmed entry. */
export const PURGE_RECONCILE_DELAY_MS = 60_000;

// ---------- hub drain scheduling (item 6) ----------

/** Delay before a coalesced drain pass starts after a trigger. */
export const PURGE_DRAIN_KICK_MS = 1_500;

/** Backoff for entries whose only registered bridges lack the capability. */
export const PURGE_CAPABILITY_RETRY_MS = 10 * 60_000;

/** lastError marker for the capability backoff (dedupes re-backoff writes). */
export const PURGE_CAPABILITY_BACKOFF_NOTE = "no capable bridge (legacy fleet)";

/**
 * Locked TTL sweep: unclaimed entries older than the TTL are removed
 * (expiry is one of the lock-serialized mutations, item 3). Claimed entries
 * expire by the reclaim rules instead — never silently while an execute may
 * be in flight.
 */
export async function expirePurgeEntries(): Promise<number> {
  const expired = await runInPurgeQueueLock(({ read, write }) => {
    const store = read();
    const now = Date.now();
    let removed = 0;
    for (const [key, entry] of Object.entries(store.entries)) {
      if (entry.claim) continue;
      if (now - entry.requestedAt <= PURGE_ENTRY_TTL_MS) continue;
      delete store.entries[key];
      removed += 1;
      warn(
        `purge-queue: entry ${entry.sid.slice(0, 8)} expired after ${Math.round(
          PURGE_ENTRY_TTL_MS / 86_400_000,
        )}d (purge never completed)`,
      );
    }
    if (removed === 0) return 0;
    return write(store) ? removed : 0;
  });
  return expired ?? 0;
}

// ---------- observation ----------

/** Snapshot of every entry (unlocked read — observation only, never decides). */
export function readPurgeEntries(): PurgeQueueEntry[] {
  return Object.values(readStoreLenient().entries);
}

/** One entry by key (unlocked read — observation only). */
export function readPurgeEntry(key: string): PurgeQueueEntry | undefined {
  return readStoreLenient().entries[key];
}

/**
 * Entries still pending — the drain's input: tombstone applied, backoff
 * elapsed, and either unclaimed or held by an ABANDONED claim (a dispatcher
 * that died without a verdict must stay visible to the drain, which
 * force-reclaims it under the lock — reconcile-first — instead of the entry
 * stranding behind a dead owner forever).
 */
export function pendingPurgeEntries(): PurgeQueueEntry[] {
  const now = Date.now();
  return readPurgeEntries().filter(
    (e) =>
      e.tombstoneApplied === true &&
      now >= e.nextEligibleAt &&
      (!e.claim || claimAbandoned(e, now)),
  );
}

/** The v2 directory the store lives in (test/observability hook). */
export function zcodeV2DirForTest(): string {
  return path.dirname(storePath());
}

/** Drop every entry, generation and the store file (test hook). */
export function resetPurgeQueueForTest(): void {
  try {
    unlinkSync(storePath());
  } catch {
    /* absent — fine */
  }
}
