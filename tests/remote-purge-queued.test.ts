/**
 * Queued-purge capability route (proposal 0005): the bridge-side
 * POST /sessions/{id}/purge-queued handler through a real loopback HTTP
 * server. Proves the executor contract the hub's durable queue relies on:
 * strict parse (an unclassifiable request never reaches a destructive act),
 * the arming re-check at drain (403 = terminal for the queue), live
 * conversations blocked (retryable), the fail-closed workspace attribution
 * (missing/changed = no execution), tombstone fail-closed, every disposition
 * of the v4 deletion face (completed / blocked / unavailable / incomplete /
 * unconfirmed), the READ-ONLY reconcile pass (never re-tombstones, never
 * executes — `executeReady` hands the retry back to the hub informed), the
 * deletion-generation binding (a revival after the claim → terminal, no
 * execute), and the claim fencing (a stale token or stale binding is refused
 * BEFORE any destructive act). The queue store is REAL here (hermetic HOME);
 * destructive paths run against a THROWAWAY workspace spelling that owns no
 * real data, and the tasks index itself is mocked.
 */

import { createServer, type Server } from "node:http";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The file lock is real in every test except the lock-busy one — the flag
// makes withFileLock fail with the timeout-shaped error immediately.
const lockMock = vi.hoisted(() => ({ fail: false }));
vi.mock("../src/settings/file-lock.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/settings/file-lock.js")>();
  return {
    ...actual,
    withFileLock: async (...args: Parameters<typeof actual.withFileLock>) => {
      if (lockMock.fail) {
        const e = new Error("lock timed out") as Error & { code?: string };
        e.code = actual.FILE_LOCK_TIMEOUT_ERROR_CODE;
        throw e;
      }
      return actual.withFileLock(...args);
    },
  };
});

// tasks-index surface the queued purge consults: the tombstone re-assert,
// the CURRENT workspace attribution (fail-closed) and the row removal.
const deleteMock = vi.hoisted(() => ({
  available: true,
  calls: [] as Array<{ taskId: string; workspacePath: string }>,
  workspacePath: null as string | null,
  removedRows: [] as string[][],
}));
vi.mock("../src/tasks-index.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/tasks-index.js")>();
  return {
    ...actual,
    softDeleteTask: async (opts: { taskId: string; workspacePath: string }) => {
      deleteMock.calls.push(opts);
      return deleteMock.available;
    },
    taskWorkspacePath: async () => deleteMock.workspacePath,
    deleteTaskRows: async (ids: string[]) => {
      deleteMock.removedRows.push(ids);
      return ids.length;
    },
  };
});

import { createSessionPurgeQueuedHandler } from "../src/remote/session-delete-endpoint.js";
import {
  bumpDeletionGenerations,
  claimPurgeEntry,
  markPurgeTombstonesApplied,
  purgeEntryKey,
  readPurgeEntry,
  recordPurgeIntents,
  resetPurgeQueueForTest,
  withPurgeEntry,
} from "../src/remote/purge-queue.js";
import { ZcodeAcpServer } from "../src/server.js";

// Every destructive path here runs against a workspace that owns nothing —
// the mock above is the only "index" it touches.
const WORKSPACE = "/throwaway/purge-queued-ws";

const cleanups: Array<() => Promise<void> | void> = [];

beforeEach(() => {
  resetPurgeQueueForTest();
  deleteMock.available = true;
  deleteMock.calls = [];
  deleteMock.workspacePath = WORKSPACE;
  deleteMock.removedRows = [];
});

afterEach(async () => {
  lockMock.fail = false;
  deleteMock.available = true;
  deleteMock.calls = [];
  deleteMock.workspacePath = WORKSPACE;
  deleteMock.removedRows = [];
  vi.unstubAllEnvs();
  while (cleanups.length) {
    const stop = cleanups.pop()!;
    await stop();
  }
  resetPurgeQueueForTest();
});

/** Boot the queued-purge handler on an ephemeral port; returns its base URL. */
async function bootPurgeQueued(server: ZcodeAcpServer): Promise<string> {
  const handler = createSessionPurgeQueuedHandler(server);
  const httpServer: Server = createServer((req, res) => {
    const match = new URL(req.url ?? "/", "http://127.0.0.1").pathname.match(
      /^\/sessions\/([^/]+)\/purge-queued$/,
    );
    if (match) handler(req, res, match[1]!);
    else {
      res.writeHead(404, { "Content-Type": "text/plain" });
      res.end("not found");
    }
  });
  await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => new Promise<void>((resolve) => httpServer.close(() => resolve())));
  const addr = httpServer.address();
  return `http://127.0.0.1:${typeof addr === "object" && addr ? addr.port : 0}`;
}

/**
 * Seed one durably queued entry the way the hub leaves it before a dispatch:
 * intent recorded, tombstone phase applied, claim taken. Returns the claim
 * whose token/operationId/generation the dispatch must present.
 */
async function seed(sid: string, workspace: string = WORKSPACE) {
  const recorded = await recordPurgeIntents([{ workspacePath: workspace, sid, armed: true }]);
  expect(recorded?.recorded).toEqual([purgeEntryKey(workspace, sid)]);
  await markPurgeTombstonesApplied([purgeEntryKey(workspace, sid)]);
  const claim = await claimPurgeEntry(purgeEntryKey(workspace, sid));
  if (!claim) throw new Error("seed: claim failed");
  return claim;
}

interface SeedClaim {
  token: string;
  operationId: string;
  generation: number;
}

function queuedBody(
  workspace: string,
  sid: string,
  claim: SeedClaim,
  overrides: Record<string, unknown> = {},
): RequestInit {
  return {
    method: "POST",
    body: JSON.stringify({
      workspacePath: workspace,
      generation: claim.generation,
      operationId: claim.operationId,
      claimToken: claim.token,
      ...overrides,
    }),
  };
}

// The fake backend closes over its frames; map request fn → frames so tests
// can assert the wire through deletionFrames() without changing the shape.
const requestFrames = new WeakMap<
  object,
  Array<{ method: string; params: Record<string, unknown> }>
>();

/** The frames of the backend this test installed on `server`. */
function deletionFrames(
  server: ZcodeAcpServer,
): Array<{ method: string; params: Record<string, unknown> }> {
  const request = (server.backend as unknown as { request?: object } | undefined)?.request;
  return requestFrames.get(request ?? {}) ?? [];
}

/** Fake backend scripting the v4 deletion face; records every frame. */
function deletionBackend(script: {
  preview: { revision?: string; blockedReason?: string; completed?: boolean } | { error: string };
  execute?: { status: string; reason?: string } | { error: string } | "throw";
}): {
  backend: { isDead: boolean; request: unknown };
  frames: Array<{ method: string; params: Record<string, unknown> }>;
} {
  const frames: Array<{ method: string; params: Record<string, unknown> }> = [];
  const request = async (
    _id: number,
    method: string,
    params: Record<string, unknown>,
  ): Promise<{ result?: unknown; error?: { message: string } }> => {
    frames.push({ method, params });
    if (method === "v4/storage/sessionData/deletionPreview") {
      return "error" in script.preview
        ? { error: { message: script.preview.error } }
        : { result: script.preview };
    }
    if (method === "v4/storage/sessionData/deletionExecute") {
      if (!script.execute) throw new Error("unexpected execute call");
      if (script.execute === "throw") throw new Error("reply lost in flight");
      return "error" in script.execute
        ? { error: { message: script.execute.error } }
        : { result: script.execute };
    }
    throw new Error(`unexpected method ${method}`);
  };
  requestFrames.set(request, frames);
  return {
    frames,
    backend: { isDead: false, request },
  };
}

const executeFrames = (frames: Array<{ method: string }>) =>
  frames.filter((f) => f.method === "v4/storage/sessionData/deletionExecute");

describe("queued-purge endpoint — gate and validation", () => {
  it("rejects a malformed or absent binding with 400 — nothing destructive runs", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_bad1");
    const server = new ZcodeAcpServer();
    server.backend = deletionBackend({ preview: { revision: "r" } }).backend as never;
    const base = await bootPurgeQueued(server);

    // Missing claimToken.
    const noToken = await fetch(`${base}/sessions/sess_qp_bad1/purge-queued`, {
      method: "POST",
      body: JSON.stringify({
        workspacePath: WORKSPACE,
        generation: claim.generation,
        operationId: claim.operationId,
      }),
    });
    expect(noToken.status).toBe(400);

    // No body at all.
    const empty = await fetch(`${base}/sessions/sess_qp_bad1/purge-queued`, { method: "POST" });
    expect(empty.status).toBe(400);

    // Bad session id charset.
    const badSid = await fetch(
      `${base}/sessions/bad!!id/purge-queued`,
      queuedBody(WORKSPACE, "x", claim),
    );
    expect(badSid.status).toBe(400);

    // Non-POST method.
    const get = await fetch(`${base}/sessions/sess_qp_bad1/purge-queued`);
    expect(get.status).toBe(405);

    expect(deleteMock.calls).toEqual([]);
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_bad1"))?.disposition).toBeUndefined();
  });

  it("re-checks arming at drain — 403 with nothing applied (item 12: terminal for the queue)", async () => {
    const claim = await seed("sess_qp_unarmed");
    const server = new ZcodeAcpServer();

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_unarmed/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_unarmed", claim),
    );
    expect(res.status).toBe(403);
    expect(await res.text()).toMatch(/purge disabled/);
    expect(deleteMock.calls).toEqual([]);
  });

  it("answers blocked (retryable) for a session this bridge holds live", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_live");
    const server = new ZcodeAcpServer();
    server.registerSession("s-live", "sess_qp_live");
    server.markSessionActive("s-live");

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_live/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_live", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "blocked",
      reason: "session is live",
    });
    expect(deleteMock.calls).toEqual([]);
  });
});

describe("queued-purge endpoint — fail-closed attribution (item 7)", () => {
  it("an unreadable attribution answers unavailable — no preview, no tombstone", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_noatt");
    deleteMock.workspacePath = null;
    const server = new ZcodeAcpServer();

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_noatt/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_noatt", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "unavailable",
      reason: "workspace attribution unavailable",
    });
    expect(deleteMock.calls).toEqual([]);
    await vi.waitFor(() => {
      expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_noatt"))?.disposition?.outcome).toBe(
        "unavailable",
      );
    });
  });

  it("a changed attribution answers terminal — the intent is not authorized against a moved session", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_moved");
    deleteMock.workspacePath = "/another/workspace";
    const server = new ZcodeAcpServer();

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_moved/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_moved", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "terminal",
      reason: "workspace attribution changed",
    });
    expect(deleteMock.calls).toEqual([]);
    await vi.waitFor(() => {
      expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_moved"))?.disposition?.outcome).toBe(
        "terminal",
      );
    });
  });

  it("a failed tombstone write is fail-closed — never destroy bytes a tombstone could not hide", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_notomb");
    deleteMock.available = false;
    const server = new ZcodeAcpServer();

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_notomb/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_notomb", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "unavailable",
      reason: "tombstone unavailable",
    });
    expect(executeFrames(deletionFrames(server))).toEqual([]);
    await vi.waitFor(() => {
      expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_notomb"))?.disposition?.outcome).toBe(
        "unavailable",
      );
    });
  });
});

describe("queued-purge endpoint — the v4 face, dispositions end to end", () => {
  it("happy path: tombstone re-assert → preview → execute(deleted) → completed, row removed", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_ok");
    const { backend, frames } = deletionBackend({
      preview: { revision: "rev-1" },
      execute: { status: "deleted" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_ok/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_ok", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({ ok: true, disposition: "completed" });

    // Hide before destroy, re-asserted at execution with the INTENT's workspace.
    expect(deleteMock.calls).toEqual([{ taskId: "sess_qp_ok", workspacePath: WORKSPACE }]);
    expect(frames.map((f) => f.method)).toEqual([
      "v4/storage/sessionData/deletionPreview",
      "v4/storage/sessionData/deletionExecute",
    ]);
    // The execute carries the dispatch's revision and the claim's DURABLE
    // operation identity (upstream dedups a re-dispatch of the same intent
    // by it — item 9).
    expect(frames[1]!.params).toMatchObject({
      sessionId: "sess_qp_ok",
      workspace: { workspacePath: WORKSPACE },
      revision: "rev-1",
      operationId: claim.operationId,
    });
    expect(deleteMock.removedRows).toEqual([["sess_qp_ok"]]);
    // Durable evidence written by the bridge inside the store lock (item 9).
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_ok"))?.disposition).toMatchObject({
      outcome: "completed",
      operationId: claim.operationId,
    });
  });

  it("a preview completion receipt (a previous execute finished) removes the row, never re-executes", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_receipt");
    const { backend, frames } = deletionBackend({ preview: { completed: true } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_receipt/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_receipt", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({ ok: true, disposition: "completed" });
    expect(frames.map((f) => f.method)).toEqual(["v4/storage/sessionData/deletionPreview"]);
    expect(deleteMock.removedRows).toEqual([["sess_qp_receipt"]]);
    await vi.waitFor(() => {
      expect(
        readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_receipt"))?.disposition?.outcome,
      ).toBe("completed");
    });
  });

  it("not-found without reconciliation is blocked (a soft delete is indistinguishable)", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_nf");
    const { backend, frames } = deletionBackend({ preview: { blockedReason: "not-found" } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_nf/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_nf", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "blocked",
      reason: "not-found",
    });
    expect(frames.map((f) => f.method)).toEqual(["v4/storage/sessionData/deletionPreview"]);
    await vi.waitFor(() => {
      expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_nf"))?.disposition?.outcome).toBe(
        "blocked",
      );
    });
  });

  it("an upstream running/in-use block is a retryable blocked disposition", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_busy");
    const { backend } = deletionBackend({ preview: { blockedReason: "running" } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_busy/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_busy", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "blocked",
      reason: "running",
    });
  });

  it("a preview transport failure is unavailable — retryable, nothing destructive ran", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_flaky");
    const { backend } = deletionBackend({ preview: { error: "gateway went away" } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_flaky/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_flaky", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "unavailable",
      reason: expect.stringContaining("preview failed"),
    });
    expect(executeFrames(deletionFrames(server))).toEqual([]);
  });

  it("an incomplete execution is receipt-aware — retry completes it upstream, entry kept", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_half");
    const { backend, frames } = deletionBackend({
      preview: { revision: "rev-2" },
      execute: { status: "incomplete", reason: "EACCES" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_half/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_half", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "incomplete",
      reason: expect.stringContaining("EACCES"),
    });
    expect(frames.map((f) => f.method)).toEqual([
      "v4/storage/sessionData/deletionPreview",
      "v4/storage/sessionData/deletionExecute",
    ]);
    expect(deleteMock.removedRows).toEqual([]);
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_half"))).toMatchObject({
      disposition: { outcome: "incomplete" },
    });
  });

  it("an execute whose reply is lost after a possible dispatch is UNCONFIRMED — never a blind retry", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_lost");
    const { backend } = deletionBackend({
      preview: { revision: "rev-3" },
      execute: "throw",
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_lost/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_lost", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "unconfirmed",
      reason: expect.stringContaining("execute lost"),
    });
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_lost"))).toMatchObject({
      disposition: { outcome: "unconfirmed" },
    });
  });
});

describe("queued-purge endpoint — reconcile-first (items 5 + 10)", () => {
  it("reconcile + not-found is the TERMINAL verdict — positive evidence, entry retired by the hub", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_rec_nf");
    await withPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_rec_nf"), (e) =>
      e ? { ...e, awaitingReconcile: true } : e,
    );
    const { backend, frames } = deletionBackend({ preview: { blockedReason: "not-found" } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_rec_nf/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_rec_nf", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "terminal",
      reason: "not-found after reconciliation",
    });
    // READ-ONLY: no tombstone re-create, no execute.
    expect(deleteMock.calls).toEqual([]);
    expect(executeFrames(frames)).toEqual([]);
    await vi.waitFor(() => {
      expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_rec_nf"))?.disposition?.outcome).toBe(
        "terminal",
      );
    });
  });

  it("reconcile + revision proves the data survived — executeReady, never executes, never re-tombstones", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_rec_rev");
    await withPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_rec_rev"), (e) =>
      e ? { ...e, awaitingReconcile: true } : e,
    );
    const { backend, frames } = deletionBackend({ preview: { revision: "rev-4" } });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_rec_rev/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_rec_rev", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      executeReady: true,
      reason: expect.stringContaining("still present"),
    });
    expect(frames.map((f) => f.method)).toEqual(["v4/storage/sessionData/deletionPreview"]);
    expect(deleteMock.calls).toEqual([]);
    // The entry is untouched apart from the claim — the hub's executeReady
    // path clears the reconcile wait and re-dispatches an informed execute.
    expect(
      readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_rec_rev"))?.disposition,
    ).toBeUndefined();
  });
});

describe("queued-purge endpoint — generation binding and claim fencing", () => {
  it("a revival after the claim bumps the generation — terminal, no execute (item 8)", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_reopen");
    // The session was reopened after the intent was queued: tasks-index
    // bumped the deletion generation BEFORE the tombstone flip.
    expect(await bumpDeletionGenerations(["sess_qp_reopen"])).toBe(true);
    const { backend, frames } = deletionBackend({
      preview: { revision: "rev-5" },
      execute: { status: "deleted" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_reopen/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_reopen", claim),
    );
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "terminal",
      reason: expect.stringContaining("generation stale"),
    });
    // The fence passed (dispatch binding matches the claim), the re-check
    // caught the revival: preview may run, the EXECUTE never does.
    expect(executeFrames(frames)).toEqual([]);
    expect(deleteMock.removedRows).toEqual([]);
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_reopen"))).toMatchObject({
      disposition: {
        outcome: "terminal",
        reason: "deletion generation stale (session reopened)",
      },
    });
  });

  it("a dispatch bound to an older intent generation is refused 409 before any destructive act", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_stalebind");
    const { backend } = deletionBackend({
      preview: { revision: "rev-6" },
      execute: { status: "deleted" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_stalebind/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_stalebind", claim, {
        generation: claim.generation + 999,
      }),
    );
    expect(res.status).toBe(409);
    expect(executeFrames(deletionFrames(server))).toEqual([]);
  });

  it("a dispatch presenting a non-current claim token is refused 409 (fencing, item 9)", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    await seed("sess_qp_fence");
    const { backend } = deletionBackend({
      preview: { revision: "rev-7" },
      execute: { status: "deleted" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;

    const res = await fetch(
      `${await bootPurgeQueued(server)}/sessions/sess_qp_fence/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_fence", {
        token: "bogus-token",
        operationId: "op-bogus",
        generation: 0,
      }),
    );
    expect(res.status).toBe(409);
    expect(executeFrames(deletionFrames(server))).toEqual([]);
    expect(deleteMock.removedRows).toEqual([]);
  });
});

describe("queued-purge endpoint — degraded machinery", () => {
  it("a store lock that never comes up answers unavailable — retryable, nothing destructive ran", async () => {
    vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
    const claim = await seed("sess_qp_lock");
    const { backend } = deletionBackend({
      preview: { revision: "rev-8" },
      execute: { status: "deleted" },
    });
    const server = new ZcodeAcpServer();
    server.backend = backend as never;
    const base = await bootPurgeQueued(server);

    lockMock.fail = true;
    const res = await fetch(
      `${base}/sessions/sess_qp_lock/purge-queued`,
      queuedBody(WORKSPACE, "sess_qp_lock", claim),
    );
    lockMock.fail = false;
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      disposition: "unavailable",
      reason: "purge queue lock busy",
    });
    expect(executeFrames(deletionFrames(server))).toEqual([]);
    expect(deleteMock.removedRows).toEqual([]);
    // No disposition recorded: the critical section never ran, the entry is
    // exactly as the dispatcher left it (the drain retries it).
    expect(readPurgeEntry(purgeEntryKey(WORKSPACE, "sess_qp_lock"))?.disposition).toBeUndefined();
  });
});
