/**
 * Remote session delete endpoints, served on the bridge's loopback HTTP server
 * and byte-proxied by the hub at POST /api/instances/{id}/sessions/{sessionId}/delete.
 *
 * "Delete" is by default the upstream App's soft delete: the tasks-index row
 * gets deleted=1, every listing (this bridge's /sessions history, the hub's
 * project list, the desktop App sidebar) hides the session, and the backend
 * store keeps the conversation bytes — reversible, never a purge. The id is
 * the RAW backend sid (the /sessions listing's currency, same as the
 * pass-through resume). Live conversations are refused (409): a delete
 * reaching one means a stale client — the listing never offers them.
 *
 * `{"purge": true}` (opt-in, and only when the machine is armed via
 * `delete.purge` in the user config or ZCODE_ACP_DELETE_PURGE=1) physically
 * destroys the bytes through the upstream 3.18+ v4 face —
 * `storage/sessionData/deletionPreview` → `deletionExecute` with its sha256
 * revision guard, busy/in-use blocking and retained-artifact allowlist
 * (ADR-0031's 2026-11-12 revision: the bridge never mints deletes itself;
 * physical delete goes through the upstream face only). The tombstone is
 * written FIRST (hide before the slow purge), so any purge failure degrades
 * to the plain soft delete; a completed purge removes the tasks row (its
 * bytes are gone — the row would be a zombie every reader filters around).
 *
 * `POST /sessions/{sid}/purge-queued` is the QUEUED-purge capability route
 * (proposal 0005): the hub's durable purge queue dispatches here ONLY to
 * bridges that advertise the capability (the route's existence is the gate —
 * a legacy #376 bridge answers 404 harmlessly, and a field on the legacy
 * /delete route was rejected as the gate precisely because an old handler
 * would ignore unknown body fields and run an UNGUARDED purge). The request
 * carries the queued intent's binding (workspace, deletion generation) and
 * its fencing claim; the handler recomputes the session's CURRENT workspace
 * attribution, refuses on mismatch or unreadable attribution (fail closed),
 * re-checks arming (403 → terminal for the queue) and re-checks the deletion
 * generation inside the purge-queue store's file lock, so a tombstone revival
 * (generation bump) can only linearize before the check or after the execute.
 * Every classified outcome is answered as a machine-readable disposition
 * (completed / incomplete / blocked / unavailable / unconfirmed / terminal)
 * and recorded durably in the queue store by the bridge itself, so a hub
 * death mid-relay still leaves the execution "known settled".
 */

import { randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";

import { hardDeleteArmed } from "../config/user-config.js";
import type { ZcodeAcpServer } from "../server.js";
import { deleteTaskRows, retireTasks, softDeleteTask, taskWorkspacePath } from "../tasks-index.js";
import { log, warn } from "../utils.js";
import {
  purgeEntryKey,
  purgeGenerationOf,
  readPurgeEntry,
  recordPurgeDisposition,
  runInPurgeQueueLock,
  type PurgeDisposition,
} from "./purge-queue.js";
import { liveZcodeSids } from "./session-list-endpoint.js";

/** Same charset gate as the hub's beforeId/sessionId validation. */
const SESSION_ID_RE = /^[\w.:-]+$/;

/** The v4 deletion face moves files — give preview and execute room. */
const DELETION_RPC_TIMEOUT_MS = 30000;

function sendText(res: ServerResponse, code: number, message: string): void {
  if (res.writableEnded) return;
  res.writeHead(code, { "Content-Type": "text/plain" });
  res.end(message);
}

function sendJson(res: ServerResponse, code: number, body: Record<string, unknown>): void {
  const payload = JSON.stringify(body);
  res.writeHead(code, {
    "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(payload),
  });
  res.end(payload);
}

/** Read one small optional JSON body (`{"purge": true}`); absent or non-JSON
 * reads as undefined — older clients send no body at all. */
async function readOptionalJson(
  req: IncomingMessage,
): Promise<Record<string, unknown> | undefined> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(chunk as Buffer);
    if (chunks.reduce((n, c) => n + c.length, 0) > 65536) {
      return undefined; // oversized — not a body shape we defined
    }
  }
  if (!chunks.length) return undefined;
  try {
    const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

/** The preview/execute result shapes of the upstream v4 face (strict-zod on
 * the backend side; read leniently here — unknown keys and missing fields
 * degrade to the reason strings below, never a crash). */
interface DeletionPreview {
  revision?: string;
  blockedReason?: string;
  completed?: boolean;
}
interface DeletionResult {
  status?: string;
  reason?: string;
}

/** Outcome of a purge attempt: `blocked` maps to HTTP 409 (upstream guards),
 * everything else answers 200 with an honest `purged` flag — the tombstone
 * already stands, so a degraded purge is a soft delete, not a failure. */
type PurgeOutcome =
  { kind: "purged" } | { kind: "degraded"; reason: string } | { kind: "blocked"; reason: string };

async function purgeSessionBytes(server: ZcodeAcpServer, sessionId: string): Promise<PurgeOutcome> {
  let backend;
  try {
    backend = await server.ensureBackend();
  } catch (e) {
    return {
      kind: "degraded",
      reason: `backend unavailable: ${e instanceof Error ? e.message : String(e)}`,
    };
  }
  // The store must answer with the SAME workspace path or the preview refuses
  // with identity-mismatch — prefer the tasks row's recorded attribution over
  // the serve bridge's pinned cwd (imported sessions may predate the pin).
  const workspacePath = (await taskWorkspacePath(sessionId)) ?? server.projectCwd();
  let preview: DeletionPreview | undefined;
  try {
    const resp = await backend.request(
      server.nextId(),
      "v4/storage/sessionData/deletionPreview",
      { sessionId, workspace: { workspacePath } },
      DELETION_RPC_TIMEOUT_MS,
    );
    if (resp.error) {
      return { kind: "degraded", reason: `preview failed: ${resp.error.message ?? "unknown"}` };
    }
    preview = (resp.result ?? {}) as DeletionPreview;
  } catch (e) {
    return {
      kind: "degraded",
      reason: `preview failed: ${e instanceof Error ? e.message : String(e)}`,
    };
  }
  if (preview?.completed) {
    // A previous execution already destroyed the bytes — finish the record.
    await deleteTaskRows([sessionId]);
    return { kind: "purged" };
  }
  if (preview?.blockedReason) {
    if (preview.blockedReason === "not-found") {
      // Physically gone or soft-deleted upstream — resume refuses both, so
      // the row RETIRES (never revivable) instead of holding a zombie tombstone.
      await retireTasks([sessionId]);
      return { kind: "degraded", reason: "not-found" };
    }
    return { kind: "blocked", reason: preview.blockedReason };
  }
  if (!preview?.revision) {
    return { kind: "degraded", reason: "preview returned no revision" };
  }
  try {
    const resp = await backend.request(
      server.nextId(),
      "v4/storage/sessionData/deletionExecute",
      {
        sessionId,
        workspace: { workspacePath },
        revision: preview.revision,
        operationId: randomUUID(),
      },
      DELETION_RPC_TIMEOUT_MS,
    );
    if (resp.error) {
      return { kind: "degraded", reason: `execute failed: ${resp.error.message ?? "unknown"}` };
    }
    const result = (resp.result ?? {}) as DeletionResult;
    if (result.status === "deleted") {
      await deleteTaskRows([sessionId]);
      return { kind: "purged" };
    }
    if (result.status === "incomplete") {
      // Admitted but some files failed — upstream keeps the deletion receipt
      // and a retry completes it; the tombstone hides the session meanwhile.
      warn(`purge of ${sessionId.slice(0, 8)} incomplete: ${result.reason ?? "unknown"}`);
      return { kind: "degraded", reason: `incomplete: ${result.reason ?? "unknown"}` };
    }
    return { kind: "blocked", reason: result.reason ?? result.status ?? "unknown" };
  } catch (e) {
    return {
      kind: "degraded",
      reason: `execute failed: ${e instanceof Error ? e.message : String(e)}`,
    };
  }
}

async function handleDelete(
  server: ZcodeAcpServer,
  req: IncomingMessage,
  res: ServerResponse,
  sessionId: string,
): Promise<void> {
  const body = await readOptionalJson(req);
  const purge = body?.["purge"] === true;

  if (!SESSION_ID_RE.test(sessionId)) {
    sendText(res, 400, "invalid sessionId");
    return;
  }
  if (purge && !hardDeleteArmed()) {
    // Refuse the WHOLE request, tombstone included: the client asked for a
    // purge, and silently soft-deleting would read as success.
    sendText(
      res,
      403,
      "purge disabled — arm it via delete.purge in the user config or ZCODE_ACP_DELETE_PURGE=1",
    );
    return;
  }
  if (liveZcodeSids(server).has(sessionId)) {
    sendText(res, 409, "session is live — stop or close it first");
    return;
  }
  // The serve bridge is pinned to one project (ADR-0014), so projectCwd() is
  // the tombstone row's workspace — also the fallback attribution for a
  // session that never had a tasks row.
  const ok = await softDeleteTask({
    taskId: sessionId,
    workspacePath: server.projectCwd(),
  });
  if (!ok) {
    sendText(res, 503, "tasks index unavailable");
    return;
  }
  if (!purge) {
    log(`remote: session ${sessionId.slice(0, 8)} soft-deleted (tombstone)`);
    sendJson(res, 200, { ok: true, deleted: true });
    return;
  }
  const outcome = await purgeSessionBytes(server, sessionId);
  if (outcome.kind === "purged") {
    log(`remote: session ${sessionId.slice(0, 8)} purged (v4 deletion face)`);
    sendJson(res, 200, { ok: true, deleted: true, purged: true });
    return;
  }
  if (outcome.kind === "blocked") {
    // The tombstone stands; the purge itself was refused by the upstream
    // guards (running / in-use / changed) — the client may retry later.
    sendJson(res, 409, { ok: false, deleted: true, purged: false, reason: outcome.reason });
    return;
  }
  log(`remote: session ${sessionId.slice(0, 8)} soft-deleted (purge degraded: ${outcome.reason})`);
  sendJson(res, 200, { ok: true, deleted: true, purged: false, reason: outcome.reason });
}

/**
 * Build the /sessions/{id}/delete request handler for the loopback endpoint.
 * Async failures degrade to a status code, never into the event loop.
 */
export function createSessionDeleteHandler(
  server: ZcodeAcpServer,
): (req: IncomingMessage, res: ServerResponse, sessionId: string) => void {
  return (req, res, sessionId) => {
    if (req.method !== "POST") {
      sendText(res, 405, "method not allowed");
      return;
    }
    void handleDelete(server, req, res, sessionId).catch(() => {
      if (res.headersSent) res.destroy();
      else sendText(res, 500, "internal error");
    });
  };
}

// ---------- queued purge (proposal 0005: the durable queue's executor) ----------

/** The queued intent binding the hub dispatches with a queued purge. */
interface QueuedPurgeRequest {
  workspacePath: string;
  generation: number;
  operationId: string;
  claimToken: string;
}

function parseQueuedPurgeBody(
  raw: Record<string, unknown> | undefined,
): QueuedPurgeRequest | undefined {
  if (!raw) return undefined;
  const workspacePath = raw["workspacePath"];
  const generation = raw["generation"];
  const operationId = raw["operationId"];
  const claimToken = raw["claimToken"];
  if (typeof workspacePath !== "string" || workspacePath.length === 0) return undefined;
  if (typeof generation !== "number" || !Number.isFinite(generation)) return undefined;
  if (typeof operationId !== "string" || operationId.length === 0) return undefined;
  if (typeof claimToken !== "string" || claimToken.length === 0) return undefined;
  return { workspacePath, generation, operationId, claimToken };
}

/** The purge-queue store lock is held across the destructive execute; the
 * acquire wait must outlive another bridge's whole execute window. */
const QUEUED_EXECUTE_LOCK_WAIT_MS = 45_000;

interface QueuedAnswer {
  disposition?: PurgeDisposition;
  reason?: string;
  /** Reconcile verdict: data still present — the hub may dispatch an execute. */
  executeReady?: boolean;
}

/**
 * Run the read-only preview and map it to a disposition. `reconcile` marks
 * the not-found reading: at EXECUTE time a not-found cannot distinguish byte
 * removal from a soft delete (item 10), so it becomes `unconfirmed`
 * (reconcile first); after reconciliation the SAME not-found is the
 * terminal verdict (item 5).
 */
async function runDeletionPreview(
  server: ZcodeAcpServer,
  sessionId: string,
  workspacePath: string,
  reconcile: boolean,
): Promise<{ kind: "answer"; answer: QueuedAnswer } | { kind: "revision"; revision: string }> {
  let preview: DeletionPreview | undefined;
  try {
    const resp = await backendRequest(server, "v4/storage/sessionData/deletionPreview", {
      sessionId,
      workspace: { workspacePath },
    });
    if (resp.error) {
      return {
        kind: "answer",
        answer: {
          disposition: "unavailable",
          reason: `preview failed: ${resp.error.message ?? "unknown"}`,
        },
      };
    }
    preview = (resp.result ?? {}) as DeletionPreview;
  } catch (e) {
    return {
      kind: "answer",
      answer: {
        disposition: "unavailable",
        reason: `preview failed: ${e instanceof Error ? e.message : String(e)}`,
      },
    };
  }
  if (preview?.completed === true) {
    // Positive completion receipt (item 10): a previous execution destroyed
    // the bytes — finish the record, never re-execute. Runtime-validated:
    // a malformed truthy value must not read as a receipt.
    await deleteTaskRows([sessionId]);
    return { kind: "answer", answer: { disposition: "completed" } };
  }
  if (preview?.blockedReason) {
    if (preview.blockedReason === "not-found" && reconcile) {
      return {
        kind: "answer",
        answer: { disposition: "terminal", reason: "not-found after reconciliation" },
      };
    }
    return { kind: "answer", answer: { disposition: "blocked", reason: preview.blockedReason } };
  }
  if (typeof preview?.revision !== "string" || preview.revision.length === 0) {
    return {
      kind: "answer",
      answer: { disposition: "unavailable", reason: "preview returned no revision" },
    };
  }
  return { kind: "revision", revision: preview.revision };
}

/** One backend RPC with the shared deletion-face timeout. */
async function backendRequest(
  server: ZcodeAcpServer,
  method: string,
  params: Record<string, unknown>,
): Promise<{ result?: unknown; error?: { message?: string } }> {
  const backend = await server.ensureBackend();
  return backend.request(server.nextId(), method, params, DELETION_RPC_TIMEOUT_MS) as Promise<{
    result?: unknown;
    error?: { message?: string };
  }>;
}

async function handleQueuedPurge(
  server: ZcodeAcpServer,
  req: IncomingMessage,
  res: ServerResponse,
  sessionId: string,
): Promise<void> {
  const parsed = await readOptionalJson(req);
  const body = parseQueuedPurgeBody(parsed);
  // Strict before anything else: an unclassifiable request must never reach
  // a destructive act with partial binding.
  if (!SESSION_ID_RE.test(sessionId) || !body) {
    sendText(res, 400, "invalid queued-purge request");
    return;
  }
  // Arming re-check at drain (item 12): a 403 here is TERMINAL for the
  // queued intent (retire + report), never a retry.
  if (!hardDeleteArmed()) {
    sendText(
      res,
      403,
      "purge disabled — arm it via delete.purge in the user config or ZCODE_ACP_DELETE_PURGE=1",
    );
    return;
  }
  const answer = (a: QueuedAnswer): void => {
    sendJson(res, 200, {
      ok: true,
      operationId: body.operationId,
      ...(a.disposition !== undefined ? { disposition: a.disposition } : {}),
      ...(a.reason !== undefined ? { reason: a.reason } : {}),
      ...(a.executeReady !== undefined ? { executeReady: a.executeReady } : {}),
    });
  };
  const recordOutcome = async (disposition: PurgeDisposition, reason?: string): Promise<void> => {
    // Durable evidence, fenced by the claim token: even if the hub dies
    // before recording, the entry reads "known settled" (item 9). AWAITED
    // before the answer — a reply that outruns its own disposition record
    // leaves the outcome to a race the sweep may not win.
    const ok = await recordPurgeDisposition(
      purgeEntryKey(body.workspacePath, sessionId),
      body.claimToken,
      disposition,
      reason,
      body.operationId,
      body.generation,
    );
    if (!ok) {
      warn(
        `purge-queue: queued purge of ${sessionId.slice(0, 8)} disposition ${disposition} did not persist — the claim's reclaim rules cover it`,
      );
    }
  };

  // Live conversations are never purged — blocked (retryable), not refused:
  // the drain re-visits after the conversation closes.
  if (liveZcodeSids(server).has(sessionId)) {
    answer({ disposition: "blocked", reason: "session is live" });
    return;
  }
  // Workspace binding, fail closed (item 7): the EXECUTING bridge recomputes
  // the session's CURRENT tasks-index attribution and refuses when it
  // differs from the intent's, is missing, or is unreadable. NO fallback to
  // the bridge cwd — the upstream identity check alone can pass for a
  // workspace the intent was never authorized against.
  const currentWorkspace = await taskWorkspacePath(sessionId);
  if (!currentWorkspace) {
    const a = { disposition: "unavailable" as const, reason: "workspace attribution unavailable" };
    await recordOutcome(a.disposition, a.reason);
    answer(a);
    return;
  }
  if (currentWorkspace !== body.workspacePath) {
    const a = { disposition: "terminal" as const, reason: "workspace attribution changed" };
    await recordOutcome(a.disposition, a.reason);
    answer(a);
    return;
  }
  const entryKey = purgeEntryKey(body.workspacePath, sessionId);
  // Early fence (item 9): refuse a dispatch that no longer matches the
  // entry's CURRENT claim and generation BEFORE any write — a superseded or
  // pre-revival dispatch must not re-tombstone a reopened session, and a
  // completion receipt must not clean a row it no longer owns. The
  // authoritative re-check runs again under the store lock below.
  const early = readPurgeEntry(entryKey);
  if (
    !early ||
    early.claim?.token !== body.claimToken ||
    early.claim.operationId !== body.operationId ||
    early.generation !== body.generation
  ) {
    sendText(res, 409, "claim superseded");
    return;
  }
  // Reconcile mode (entry state, read before anything writes): the previous
  // outcome was `unconfirmed` — reconcile FIRST (READ-ONLY), never a blind
  // retry (items 5 + 10). A reconcile never re-creates a tombstone either:
  // the tombstone from the intent's own enqueue stands, and a completed
  // purge's removed row must not be resurrected as a zombie.
  const reconcile = early.awaitingReconcile === true;
  if (!reconcile) {
    // Hide before destroy, every time (the hub applied the tombstone at
    // enqueue; this re-asserts it at execution — idempotent, and the only
    // tombstone a row-less session ever gets). A failed tombstone write is
    // fail-closed: never destroy bytes a tombstone could not hide.
    const tombstoned = await softDeleteTask({
      taskId: sessionId,
      workspacePath: body.workspacePath,
    });
    if (!tombstoned) {
      const a = { disposition: "unavailable" as const, reason: "tombstone unavailable" };
      await recordOutcome(a.disposition, a.reason);
      answer(a);
      return;
    }
  }
  const previewOutcome = await runDeletionPreview(server, sessionId, body.workspacePath, reconcile);
  if (previewOutcome.kind === "answer") {
    const a = previewOutcome.answer;
    if (a.disposition) await recordOutcome(a.disposition, a.reason);
    answer(a);
    return;
  }
  if (reconcile) {
    // Reconcile dispatches NEVER execute (read-only, item 10). The revision
    // proves the data is still present — the earlier execute did not
    // complete — so the retry is INFORMED: the hub re-dispatches an execute
    // at once.
    answer({ executeReady: true, reason: "data still present after reconcile" });
    return;
  }
  // Destructive execute, serialized against tombstone revival: the
  // purge-queue store's file lock is held across the generation re-check,
  // the execute and the disposition record (item 8). A revival bump can
  // only linearize before this lock is acquired (caught by the re-check →
  // terminal) or after the execute (a no-op on destroyed bytes).
  const outcome = await runInPurgeQueueLock(
    async ({ read, write }) => {
      const store = read();
      const key = purgeEntryKey(body.workspacePath, sessionId);
      const entry = store.entries[key];
      // Fencing (item 9): the claim must still be the current one, and the
      // dispatch's generation binding must match the entry it claims. A
      // superseded or stale-bound dispatch is refused BEFORE any destructive
      // act — a re-authorized merge (new generation) voids an in-flight old
      // dispatch instead of letting it execute the stale intent.
      if (
        !entry ||
        entry.claim?.token !== body.claimToken ||
        entry.claim.operationId !== body.operationId ||
        entry.generation !== body.generation
      ) {
        return { kind: "superseded" as const };
      }
      // First-wins (item 9): a concurrent delivery carrying the SAME valid
      // claim must not re-execute over a recorded outcome — echo it instead.
      // Upstream's operation-id dedup is the last-resort guard, never the
      // bridge's first line of defense.
      if (entry.disposition) {
        return {
          kind: "answer" as const,
          answer: {
            disposition: entry.disposition.outcome,
            ...(entry.disposition.reason !== undefined ? { reason: entry.disposition.reason } : {}),
          },
        };
      }
      // Generation re-check (item 8): the intent's generation must still be
      // the session's CURRENT deletion generation. Stale = the session was
      // reopened (revival bumped it) — terminal, never a retry. Own-property
      // safe: a raw sid is the JSON key here, and inherited object names
      // ("constructor") would otherwise answer a lookup with a function.
      if (purgeGenerationOf(store, sessionId) !== entry.generation) {
        entry.disposition = {
          outcome: "terminal",
          reason: "deletion generation stale (session reopened)",
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        warn(
          `purge-queue: queued purge of ${sessionId.slice(0, 8)} rejected — deletion generation stale (session reopened)`,
        );
        return {
          kind: "answer" as const,
          answer: {
            disposition: "terminal" as const,
            reason: "deletion generation stale (session reopened)",
          },
        };
      }
      // Admission re-checks: the request-path checks ran BEFORE the preview
      // and this lock wait, which can outlast them by tens of seconds. All
      // three are cheap reads under the lock the execute is serialized on.
      if (!hardDeleteArmed()) {
        const reason = "purge disarmed while queued";
        entry.disposition = {
          outcome: "terminal",
          reason,
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        warn(`purge-queue: queued purge of ${sessionId.slice(0, 8)} — ${reason}`);
        return {
          kind: "answer" as const,
          answer: { disposition: "terminal" as const, reason },
        };
      }
      if (liveZcodeSids(server).has(sessionId)) {
        const reason = "session is live";
        entry.disposition = {
          outcome: "blocked",
          reason,
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        return { kind: "answer" as const, answer: { disposition: "blocked" as const, reason } };
      }
      const admissionWorkspace = await taskWorkspacePath(sessionId);
      if (!admissionWorkspace || admissionWorkspace !== body.workspacePath) {
        const reason = admissionWorkspace
          ? "workspace attribution changed"
          : "workspace attribution unavailable";
        entry.disposition = {
          outcome: admissionWorkspace ? "terminal" : "unavailable",
          reason,
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        warn(
          `purge-queue: queued purge of ${sessionId.slice(0, 8)} — ${reason} at execute admission`,
        );
        return {
          kind: "answer" as const,
          answer: {
            disposition: admissionWorkspace ? ("terminal" as const) : ("unavailable" as const),
            reason,
          },
        };
      }
      try {
        const resp = await backendRequest(server, "v4/storage/sessionData/deletionExecute", {
          sessionId,
          workspace: { workspacePath: body.workspacePath },
          revision: previewOutcome.revision,
          // The claim's durable operation identity: upstream dedups a
          // re-dispatch of the same intent by it (item 9).
          operationId: body.operationId,
        });
        if (resp.error) {
          const message = resp.error.message ?? "unknown";
          // The session's state VANISHED between preview and execute (another
          // actor may have completed a delete): the outcome is unknown, not a
          // known refusal — unconfirmed, reconcile first (item 10).
          if (/not.?found/i.test(message)) {
            const reason = `execute not found: ${message}`;
            entry.disposition = {
              outcome: "unconfirmed",
              reason,
              operationId: body.operationId,
              generation: body.generation,
              at: Date.now(),
            };
            entry.updatedAt = Date.now();
            write(store);
            warn(`purge-queue: queued purge of ${sessionId.slice(0, 8)} unconfirmed: ${reason}`);
            return {
              kind: "answer" as const,
              answer: { disposition: "unconfirmed" as const, reason },
            };
          }
          const reason = `execute failed: ${message}`;
          entry.disposition = {
            outcome: "unavailable",
            reason,
            operationId: body.operationId,
            generation: body.generation,
            at: Date.now(),
          };
          entry.updatedAt = Date.now();
          write(store);
          return {
            kind: "answer" as const,
            answer: { disposition: "unavailable" as const, reason },
          };
        }
        const result = (resp.result ?? {}) as DeletionResult;
        if (result.status === "deleted") {
          // The disposition is durable BEFORE the row goes: a crash after the
          // row removal must never orphan the completion evidence behind a
          // null workspace attribution (the receipt could then never be
          // re-read — taskWorkspacePath answers nothing for a removed row).
          entry.disposition = {
            outcome: "completed",
            operationId: body.operationId,
            generation: body.generation,
            at: Date.now(),
          };
          entry.updatedAt = Date.now();
          if (!write(store)) {
            warn(
              `purge-queue: queued purge of ${sessionId.slice(0, 8)} completed but the disposition did not persist — recovery re-reads the upstream receipt`,
            );
          }
          await deleteTaskRows([sessionId]);
          log(
            `remote: session ${sessionId.slice(0, 8)} purged via queued intent (v4 deletion face)`,
          );
          return { kind: "answer" as const, answer: { disposition: "completed" as const } };
        }
        if (result.status === "incomplete") {
          // Admitted but some files failed — upstream keeps the deletion
          // receipt and a RETRY completes it (receipt-aware, item 5); the
          // tombstone hides the session meanwhile.
          const reason = `incomplete: ${result.reason ?? "unknown"}`;
          entry.disposition = {
            outcome: "incomplete",
            reason,
            operationId: body.operationId,
            generation: body.generation,
            at: Date.now(),
          };
          entry.updatedAt = Date.now();
          write(store);
          warn(
            `purge-queue: queued purge of ${sessionId.slice(0, 8)} incomplete: ${result.reason ?? "unknown"}`,
          );
          return {
            kind: "answer" as const,
            answer: { disposition: "incomplete" as const, reason },
          };
        }
        // An execute reply that proves nothing (unknown status / malformed) is
        // AMBIGUOUS — the delete may or may not have been admitted.
        // unconfirmed (reconcile first), never a retryable-looking blocked.
        const reason = `ambiguous execute reply: ${result.reason ?? result.status ?? "unknown"}`;
        entry.disposition = {
          outcome: "unconfirmed",
          reason,
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        warn(`purge-queue: queued purge of ${sessionId.slice(0, 8)} unconfirmed: ${reason}`);
        return { kind: "answer" as const, answer: { disposition: "unconfirmed" as const, reason } };
      } catch (e) {
        // The outcome is UNKNOWN (timeout or lost reply AFTER a possible
        // dispatch) — `unconfirmed`: reconcile first, never a blind retry.
        const reason = `execute lost: ${e instanceof Error ? e.message : String(e)}`;
        entry.disposition = {
          outcome: "unconfirmed",
          reason,
          operationId: body.operationId,
          generation: body.generation,
          at: Date.now(),
        };
        entry.updatedAt = Date.now();
        write(store);
        warn(`purge-queue: queued purge of ${sessionId.slice(0, 8)} unconfirmed: ${reason}`);
        return { kind: "answer" as const, answer: { disposition: "unconfirmed" as const, reason } };
      }
    },
    { lockMaxWaitMs: QUEUED_EXECUTE_LOCK_WAIT_MS },
  );
  if (outcome === undefined) {
    // The store lock never came up (another bridge's execute holds it past
    // the wait, or a disk failure) — retryable, nothing destructive ran.
    answer({ disposition: "unavailable", reason: "purge queue lock busy" });
    return;
  }
  if (outcome.kind === "superseded") {
    sendText(res, 409, "claim superseded");
    return;
  }
  answer(outcome.answer);
}

/**
 * Build the /sessions/{id}/purge-queued request handler for the loopback
 * endpoint — the queued-purge capability route (proposal 0005). Async
 * failures degrade to a status code, never into the event loop.
 */
export function createSessionPurgeQueuedHandler(
  server: ZcodeAcpServer,
): (req: IncomingMessage, res: ServerResponse, sessionId: string) => void {
  return (req, res, sessionId) => {
    if (req.method !== "POST") {
      sendText(res, 405, "method not allowed");
      return;
    }
    void handleQueuedPurge(server, req, res, sessionId).catch((e: unknown) => {
      warn(
        `remote: queued purge of ${sessionId.slice(0, 8)} handler failed: ` +
          `${e instanceof Error ? e.message : String(e)}`,
      );
      if (res.headersSent) res.destroy();
      else sendText(res, 500, "internal error");
    });
  };
}
