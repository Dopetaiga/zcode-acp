/**
 * Hub-side durable purge queue (proposal 0005) — real hub on an ephemeral
 * port, fake bridges on real loopback ports. Proves the request + drain
 * contract: purge requires arming, the intent-first write-ahead (a no-bridge
 * request leaves DURABLE intents, not a silent downgrade), the capability
 * gate (a legacy-only fleet never receives a queued destructive request —
 * the entries back off with attempts untouched), the drain dispatching a
 * queued intent to a capable bridge (write-ahead recovery first), the
 * request-time live relay recording dispositions, and the 200-cap split with
 * the explicit-ID continuation. Destructive paths run against THROWAWAY
 * workspace spellings only; the tasks index is mocked.
 */

import { createServer, type Server } from "node:http";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The quota endpoints must not touch the real usage APIs in tests.
vi.mock("../src/handlers/account.js", () => ({ accountUsageStats: vi.fn() }));
vi.mock("../src/quota/index.js", () => ({ queryQuota: vi.fn() }));
vi.mock("../src/quota/ollama-cloud/index.js", () => ({ queryOcUsage: vi.fn() }));

// tasks-index surface the hub's delete routes consult. The workspaces list
// gates /api/projects; the delete routes use softDeleteWorkspaceTasks and
// workspaceTaskIds; the purge flow adds the hub-side attribution gate
// (taskWorkspacePath, item 7) and the drain's write-ahead recovery
// (softDeleteTask, per-id).
const tasksIndexMock = vi.hoisted(() => ({
  workspaces: [] as Array<{ workspacePath: string; sessions: number; lastActive: number }>,
  workspaceDeletes: [] as Array<{ workspacePath: string; dbPath?: string }>,
  taskIdsByWorkspace: new Map<string, string[]>(),
  // task_id → workspace binding for the attribution gate; an id ABSENT from
  // the map attributes to the test workspace (every test here runs against
  // WS). A test overrides entries to simulate a foreign/unbound row.
  taskWorkspaceByTaskId: new Map<string, string | null>(),
  softDeletes: [] as Array<{ taskId: string; workspacePath: string }>,
}));
vi.mock("../src/tasks-index.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/tasks-index.js")>();
  return {
    ...actual,
    listKnownWorkspaces: async () => tasksIndexMock.workspaces,
    softDeleteWorkspaceTasks: async (workspacePath: string, dbPath?: string) => {
      tasksIndexMock.workspaceDeletes.push({ workspacePath, dbPath });
      return tasksIndexMock.workspaces
        .filter((w) => w.workspacePath === workspacePath)
        .reduce((n, w) => n + w.sessions, 0);
    },
    workspaceTaskIds: async (workspacePath: string) =>
      tasksIndexMock.taskIdsByWorkspace.get(workspacePath) ?? [],
    taskWorkspacePath: async (taskId: string) =>
      tasksIndexMock.taskWorkspaceByTaskId.has(taskId)
        ? (tasksIndexMock.taskWorkspaceByTaskId.get(taskId) ?? null)
        : "/throwaway/hub-purge-ws",
    softDeleteTask: async (opts: { taskId: string; workspacePath: string }) => {
      tasksIndexMock.softDeletes.push(opts);
      return true;
    },
  };
});

import { startHub, type HubHandle } from "../src/remote/hub-server.js";
import {
  PURGE_CAPABILITY_BACKOFF_NOTE,
  PURGE_CAPABILITY_RETRY_MS,
  pendingPurgeEntries,
  purgeEntryKey,
  readPurgeEntry,
  readPurgeEntries,
  recordPurgeIntents,
  resetPurgeQueueForTest,
} from "../src/remote/purge-queue.js";

const TOKEN = "test-purge-token";

vi.setConfig({ testTimeout: 20_000 });

// Every destructive path runs against a workspace that owns nothing.
const WS = "/throwaway/hub-purge-ws";

const cleanups: Array<() => Promise<void> | void> = [];

beforeEach(() => {
  resetPurgeQueueForTest();
  tasksIndexMock.workspaces = [{ workspacePath: WS, sessions: 3, lastActive: 1 }];
  tasksIndexMock.workspaceDeletes = [];
  tasksIndexMock.taskIdsByWorkspace = new Map();
  tasksIndexMock.taskWorkspaceByTaskId = new Map();
  tasksIndexMock.softDeletes = [];
  vi.stubEnv("ZCODE_ACP_DELETE_PURGE", "1");
});

afterEach(async () => {
  vi.unstubAllEnvs();
  while (cleanups.length) {
    const stop = cleanups.pop()!;
    await stop();
  }
  resetPurgeQueueForTest();
});

/** A hub that can never spawn a bridge (incubation fails fast). */
async function startNoSpawnHub(): Promise<HubHandle> {
  const hub = await startHub({
    port: 0,
    host: "127.0.0.1",
    token: TOKEN,
    spawnServe: async () => {
      throw new Error("no spawn in tests");
    },
  });
  cleanups.push(() => hub.close());
  return hub;
}

interface BridgeRequest {
  method: string;
  path: string;
  body: Record<string, unknown>;
}

/**
 * A fake bridge on an ephemeral port. `onQueuedPurge` scripts the
 * /sessions/{sid}/purge-queued answer (default: completed, echoing the
 * operationId); every other request is answered 200 and recorded.
 */
async function startFakeBridge(
  onQueuedPurge: (sid: string, body: Record<string, unknown>) => Record<string, unknown> = (
    _sid,
    body,
  ) => ({ ok: true, disposition: "completed", operationId: body["operationId"] }),
): Promise<{ port: number; requests: BridgeRequest[] }> {
  const requests: BridgeRequest[] = [];
  const httpServer: Server = createServer((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    let raw = "";
    req.on("data", (chunk: Buffer) => (raw += chunk.toString()));
    req.on("end", () => {
      let body: Record<string, unknown> = {};
      try {
        body = raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
      } catch {
        body = {};
      }
      requests.push({ method: req.method ?? "", path: url.pathname, body });
      const queued = url.pathname.match(/^\/sessions\/([^/]+)\/purge-queued$/);
      if (queued) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify(onQueuedPurge(queued[1]!, body)));
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
    });
  });
  await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => new Promise<void>((resolve) => httpServer.close(() => resolve())));
  const addr = httpServer.address();
  return {
    port: typeof addr === "object" && addr ? addr.port : 0,
    requests,
  };
}

/** Register a serve bridge (optionally capability-flagged) with the hub. */
async function registerBridge(
  hub: HubHandle,
  port: number,
  id: string,
  queuedPurge: boolean,
  workspace: string = WS,
): Promise<Response> {
  return fetch(`http://127.0.0.1:${hub.port}/api/register`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      token: TOKEN,
      id,
      port,
      pid: 4242,
      workspace,
      origin: "serve",
      sessions: [],
      ...(queuedPurge ? { queuedPurge: true } : {}),
    }),
  });
}

async function postDelete(hub: HubHandle, body: Record<string, unknown>): Promise<Response> {
  return fetch(`http://127.0.0.1:${hub.port}/api/projects/delete`, {
    method: "POST",
    headers: { Authorization: `Bearer ${TOKEN}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

describe("hub durable purge queue — request path", () => {
  it("purge requires arming (403) and records nothing", async () => {
    vi.unstubAllEnvs(); // not armed
    const hub = await startNoSpawnHub();

    const res = await postDelete(hub, { workspacePath: WS, purge: true, ids: ["sess_arm"] });
    expect(res.status).toBe(403);
    expect(await res.text()).toMatch(/purge disabled/);
    expect(readPurgeEntries()).toEqual([]);
    expect(tasksIndexMock.workspaceDeletes).toEqual([]);
  });

  it("without purge:true it stays the plain soft delete — no intents recorded", async () => {
    const hub = await startNoSpawnHub();

    const res = await postDelete(hub, { workspacePath: WS });
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toEqual({ ok: true, deletedTasks: 3 });
    expect(readPurgeEntries()).toEqual([]);
    expect(tasksIndexMock.workspaceDeletes).toEqual([{ workspacePath: WS, dbPath: undefined }]);
  });

  it("no bridge: intent-first write-ahead — durable intents + tombstones, response reports queued", async () => {
    const hub = await startNoSpawnHub();

    const res = await postDelete(hub, {
      workspacePath: WS,
      purge: true,
      ids: ["sess_nb1", "sess_nb2"],
    });
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      purged: [],
      queued: 2,
      queuedIds: ["sess_nb1", "sess_nb2"],
      warning: expect.stringContaining("queued durably"),
    });

    // The intents STAND (write-ahead) and their tombstone phase committed.
    for (const sid of ["sess_nb1", "sess_nb2"]) {
      expect(readPurgeEntry(purgeEntryKey(WS, sid))).toMatchObject({
        workspacePath: WS,
        sid,
        tombstoneApplied: true,
        armed: true,
      });
    }
    // The tombstones applied only AFTER the intents were durable.
    expect(tasksIndexMock.workspaceDeletes).toEqual([{ workspacePath: WS, dbPath: undefined }]);
  });

  it("a store that cannot persist the intents fails the whole request (503) — no silent downgrade", async () => {
    const hub = await startNoSpawnHub();
    // Occupy the store FILE's path with a directory: every store write fails.
    const { zcodeV2DirForTest } = (await import("../src/remote/purge-queue.js")) as {
      zcodeV2DirForTest: () => string;
    };
    const { mkdirSync, rmdirSync } = await import("node:fs");
    const { join } = await import("node:path");
    const storeFile = join(zcodeV2DirForTest(), "acp-purge-queue.json");
    mkdirSync(storeFile);
    try {
      const res = await postDelete(hub, { workspacePath: WS, purge: true, ids: ["sess_fail"] });
      expect(res.status).toBe(503);
      await expect(res.json()).resolves.toMatchObject({
        ok: false,
        error: expect.stringContaining("purge queue unavailable"),
        deletedTasks: 0,
      });
      // Nothing applied: no tombstones, no intents.
      expect(tasksIndexMock.workspaceDeletes).toEqual([]);
      expect(readPurgeEntries()).toEqual([]);
    } finally {
      rmdirSync(storeFile);
    }
  });

  it("200-cap split: the overflow stays tombstoned and REPORTED, never silently queued", async () => {
    const hub = await startNoSpawnHub();
    const all = Array.from({ length: 205 }, (_, i) => `sess_cap_${String(i).padStart(3, "0")}`);
    tasksIndexMock.taskIdsByWorkspace.set(WS, all);

    const res = await postDelete(hub, { workspacePath: WS, purge: true });
    expect(res.status).toBe(200);
    const out = (await res.json()) as {
      queued: number;
      queuedIds: string[];
      overflowIds: string[];
      skipped: Array<{ id: string; reason: string }>;
    };
    expect(out.queued).toBe(200);
    expect(out.queuedIds).toEqual(all.slice(0, 200));
    expect(out.overflowIds).toEqual(all.slice(200));
    expect(out.skipped).toHaveLength(5);
    expect(out.skipped[0]).toMatchObject({
      id: "sess_cap_200",
      reason: expect.stringContaining("cap (200)"),
    });
    for (const sid of all.slice(0, 200)) {
      expect(readPurgeEntry(purgeEntryKey(WS, sid))).toMatchObject({ tombstoneApplied: true });
    }
    // The overflow was NOT queued (queueing it would bypass the bound).
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_cap_200"))).toBeUndefined();

    // The bounded continuation: re-issue with the explicit ids.
    const cont = await postDelete(hub, {
      workspacePath: WS,
      purge: true,
      ids: all.slice(200),
    });
    expect(cont.status).toBe(200);
    const contOut = (await cont.json()) as { queued: number; queuedIds: string[] };
    expect(contOut.queued).toBe(5);
    expect(contOut.queuedIds).toEqual(all.slice(200));
    for (const sid of all.slice(200)) {
      expect(readPurgeEntry(purgeEntryKey(WS, sid))).toMatchObject({ tombstoneApplied: true });
    }
  });

  it("hub-side attribution gate: an id bound elsewhere (or unbound) is reported, never queued", async () => {
    const hub = await startNoSpawnHub();
    // A row the index binds to ANOTHER workspace, and one with no binding.
    tasksIndexMock.taskWorkspaceByTaskId.set("sess_foreign", "/throwaway/other-ws");
    tasksIndexMock.taskWorkspaceByTaskId.set("sess_unbound", null);

    const res = await postDelete(hub, {
      workspacePath: WS,
      purge: true,
      ids: ["sess_foreign", "sess_unbound", "sess_ok"],
    });
    expect(res.status).toBe(200);
    const out = (await res.json()) as {
      queuedIds: string[];
      skipped: Array<{ id: string; reason: string }>;
    };
    // Only the in-workspace id was recorded and queued.
    expect(out.queuedIds).toEqual(["sess_ok"]);
    expect(out.skipped).toEqual([
      { id: "sess_foreign", reason: "workspace attribution mismatch" },
      { id: "sess_unbound", reason: "workspace attribution unavailable" },
    ]);
    // No intent was recorded for the refused ids — the hub must not even
    // RECORD a cross-workspace purge (fail-closed attribution, item 7).
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_foreign"))).toBeUndefined();
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_unbound"))).toBeUndefined();
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_ok"))).toMatchObject({
      tombstoneApplied: true,
      armed: true,
    });
  });
});

describe("hub durable purge queue — drain dispatch", () => {
  it("recovers an unapplied write-ahead phase, then dispatches the queued intent to a capable bridge", async () => {
    // Residue from a hub that died between the intent record and the
    // tombstone write: tombstoneApplied was never set.
    await recordPurgeIntents([{ workspacePath: WS, sid: "sess_recover", armed: true }]);
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_recover"))?.tombstoneApplied).not.toBe(true);

    const bridge = await startFakeBridge();
    const hub = await startNoSpawnHub();
    await registerBridge(hub, bridge.port, "inst-cap", true);

    // The register's coalesced kick drains within ~1.5s + poll margin.
    await vi.waitFor(
      () => {
        const queued = bridge.requests.filter(
          (r) => r.path === "/sessions/sess_recover/purge-queued",
        );
        expect(queued.length).toBeGreaterThan(0);
      },
      { timeout: 10_000, interval: 100 },
    );
    const [dispatch] = bridge.requests.filter(
      (r) => r.path === "/sessions/sess_recover/purge-queued",
    );
    // The dispatch carries the intent's FULL binding: workspace, generation,
    // and the claim's durable identity.
    expect(dispatch!.body).toMatchObject({ workspacePath: WS, generation: 0 });
    expect(typeof dispatch!.body["operationId"]).toBe("string");
    expect(typeof dispatch!.body["claimToken"]).toBe("string");
    // Write-ahead recovery ran hub-side before the dispatch — per-id (the
    // intent's OWN row), not a workspace-wide sweep.
    expect(tasksIndexMock.softDeletes.some((d) => d.taskId === "sess_recover")).toBe(true);
    // The bridge answered completed → the entry is consumed and removed.
    await vi.waitFor(
      () => {
        expect(readPurgeEntry(purgeEntryKey(WS, "sess_recover"))).toBeUndefined();
      },
      { timeout: 5_000, interval: 100 },
    );
  });

  it("capability gate: a legacy-only fleet never receives the queued destructive request", async () => {
    const hub = await startNoSpawnHub();
    await postDelete(hub, { workspacePath: WS, purge: true, ids: ["sess_legacy"] });
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_legacy"))).toMatchObject({
      tombstoneApplied: true,
    });

    const legacy = await startFakeBridge();
    await registerBridge(hub, legacy.port, "inst-legacy", false);

    // The register's kick coalesces onto the hub's pending startup pass, so
    // wait for the drain's verdict itself (≤ one 5s startup cadence).
    await vi.waitFor(
      () => {
        expect(readPurgeEntry(purgeEntryKey(WS, "sess_legacy"))?.lastError).toBe(
          PURGE_CAPABILITY_BACKOFF_NOTE,
        );
      },
      { timeout: 10_000, interval: 200 },
    );
    // Prove the legacy bridge saw NOTHING: no purge-queued (it has no route)
    // and no legacy /delete face either.
    expect(legacy.requests).toEqual([]);
    const entry = readPurgeEntry(purgeEntryKey(WS, "sess_legacy"));
    expect(entry).toMatchObject({
      attempts: 0, // incapability never burns an attempt
    });
    expect(entry!.nextEligibleAt).toBeGreaterThanOrEqual(
      Date.now() + PURGE_CAPABILITY_RETRY_MS - 5_000,
    );
    // The entry stays pending for the drain once a capable bridge exists.
    expect(pendingPurgeEntries().map((e) => e.sid)).not.toContain("sess_legacy");
  });

  it("request-time live relay: a capable bridge present at request time completes the purge at once", async () => {
    const bridge = await startFakeBridge();
    const hub = await startNoSpawnHub();
    await registerBridge(hub, bridge.port, "inst-live", true);

    const res = await postDelete(hub, { workspacePath: WS, purge: true, ids: ["sess_live"] });
    expect(res.status).toBe(200);
    await expect(res.json()).resolves.toMatchObject({
      ok: true,
      purged: ["sess_live"],
      queued: 0,
      dispositions: [{ id: "sess_live", disposition: "completed" }],
    });
    // The queued route (not the legacy face) carried the execution, with the
    // intent's binding.
    expect(bridge.requests.map((r) => r.path)).toEqual(["/sessions/sess_live/purge-queued"]);
    expect(bridge.requests[0]!.body).toMatchObject({ workspacePath: WS, generation: 0 });
    // completed consumes the entry.
    expect(readPurgeEntry(purgeEntryKey(WS, "sess_live"))).toBeUndefined();
    // And the completion coalesced a drain kick — no residue pending.
    await vi.waitFor(
      () => {
        expect(pendingPurgeEntries()).toEqual([]);
      },
      { timeout: 5_000, interval: 100 },
    );
  });

  it("a retryable disposition at request time leaves the intent durably queued for the drain", async () => {
    const bridge = await startFakeBridge((_sid, body) => ({
      ok: true,
      disposition: "unavailable",
      reason: "bridge busy",
      operationId: body["operationId"],
    }));
    const hub = await startNoSpawnHub();
    await registerBridge(hub, bridge.port, "inst-busy", true);

    const res = await postDelete(hub, { workspacePath: WS, purge: true, ids: ["sess_retry"] });
    expect(res.status).toBe(200);
    const out = (await res.json()) as {
      purged: string[];
      queuedIds: string[];
      dispositions: Array<{ id: string; disposition: string; reason?: string }>;
    };
    expect(out.purged).toEqual([]);
    expect(out.queuedIds).toEqual(["sess_retry"]);
    expect(out.dispositions).toEqual([
      { id: "sess_retry", disposition: "unavailable", reason: "bridge busy" },
    ]);
    // Backed off, still pending — the drain re-visits it.
    const entry = readPurgeEntry(purgeEntryKey(WS, "sess_retry"));
    expect(entry).toMatchObject({ attempts: 1 });
    expect(entry!.nextEligibleAt).toBeGreaterThan(Date.now());
    expect(pendingPurgeEntries().map((e) => e.sid)).toEqual([]);
  });
});
