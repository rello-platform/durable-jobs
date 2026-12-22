/**
 * The batch sweep under the due order (Platform KA 5650 and 5752; AUDIT 500 GD-8616 to GD-8619, GD-8881, GD-8885).
 *   - HELD ROWS ROTATE (v0.5.0): a row a gate releases to WAITING goes behind the rows due before the release.
 *   - REORDER, NEVER ADD (v0.6.0): a sweep's rows are the ones due longest, as v0.4.0 picks them; they run oldest first.
 *   - SUBJECT ORDER (v0.6.0): with `subjectOrder`, a row waits while an older one of its subject is open and not exhausted.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { drainBulkOp, drainBulkOpBatch, type OlderOpenRow, type SubjectOrder } from "./drain.js";
import { BulkOpTransientError } from "./dlq.js";
import { FakeDelegate } from "./testing/fake-delegate.js";

const T0 = Date.parse("2026-12-21T10:17:00Z");
const MIN = 60_000;
const HOUR = 60 * MIN;
const CLAIMABLE = ["PENDING", "WAITING", "FAILED"];
const at = (ms: number) => new Date(ms);

type P = { subject?: string; held?: boolean; fails?: boolean; apply?: string };

/** One table: rows, what each subject ends as, and a real drain with the package's ladder. */
function table(opts: { gate?: (p: P) => Promise<boolean>; mustNeverDrop?: boolean } = {}) {
  const d = new FakeDelegate();
  const state = new Map<string, string>();
  const ran: string[] = [];
  const drainOne = (id: string) =>
    drainBulkOp<P, P, string>({
      delegate: d,
      intentId: id,
      mustNeverDrop: opts.mustNeverDrop ?? true,
      ...(opts.gate ? { gate: (i) => opts.gate!(i.payload as P) } : {}),
      selectItems: (p) => [p],
      processItem: async (p) => {
        ran.push(id);
        if (p.fails) throw new BulkOpTransientError("fails on every try");
        if (p.subject && p.apply) state.set(p.subject, p.apply);
        return "ok";
      },
    });
  const olderOpen = async (id: string): Promise<OlderOpenRow[]> => {
    const me = d.rows.get(id)!;
    return [...d.rows.values()]
      .filter(
        (r) =>
          r.id !== id &&
          ["PENDING", "WAITING", "PROCESSING", "FAILED"].includes(r.status) &&
          (r.createdAt < me.createdAt || (r.createdAt.getTime() === me.createdAt.getTime() && r.id < me.id)) &&
          (r.payload as P).subject !== undefined &&
          (r.payload as P).subject === (me.payload as P).subject,
      )
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime())
      .map((r) => ({ id: r.id, status: r.status, claimedUntil: r.claimedUntil }));
  };
  const sweep = (ms: number, subjectOrder?: SubjectOrder, scanLimit?: number) => {
    vi.setSystemTime(at(ms));
    return drainBulkOpBatch({
      delegate: d,
      where: { status: { in: CLAIMABLE }, nextRetryAt: { lte: at(ms) } },
      drainOne,
      ...(scanLimit ? { scanLimit } : {}),
      ...(subjectOrder ? { subjectOrder } : {}),
    });
  };
  return { d, state, ran, sweep, olderOpen, drainOne };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"], now: T0 });
  vi.spyOn(console, "warn").mockImplementation(() => {});
  vi.spyOn(console, "error").mockImplementation(() => {});
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("held rows rotate (GD-8616)", () => {
  const seedHeld = (d: FakeDelegate, n: number) => {
    for (let i = 0; i < n; i++) d.seed({ id: `held-${i}`, payload: { held: true }, createdAt: at(T0 - 35 * MIN), nextRetryAt: at(T0 - 35 * MIN) });
  };

  it("RED-FIRST GD-8616: 50 held rows due earlier, one runnable retry due later: it runs at the next sweep", async () => {
    const t = table({ gate: async (p) => p.held === true });
    seedHeld(t.d, 50);
    t.d.seed({ id: "stop", payload: {}, attempts: 3, createdAt: at(T0 - 60 * MIN), nextRetryAt: at(T0 - 29 * MIN) });
    const first = await t.sweep(T0);
    expect([first.waiting, t.ran]).toEqual([50, []]);
    await t.sweep(T0 + HOUR);
    expect(t.ran).toEqual(["stop"]);
    expect(t.d.rows.get("stop")!.status).toBe("COMPLETED");
  });

  it("RED-FIRST GD-8616: a gate that THROWS releases its row behind the due work too", async () => {
    const t = table({
      gate: async (p) => {
        if (p.held) throw new Error("gate read failed");
        return false;
      },
    });
    seedHeld(t.d, 50);
    t.d.seed({ id: "stop", payload: {}, createdAt: at(T0 - 60 * MIN), nextRetryAt: at(T0 - 29 * MIN) });
    await t.sweep(T0);
    await t.sweep(T0 + HOUR);
    expect(t.ran).toEqual(["stop"]);
  });

  it("120 held rows: the runnable one is reached in ceil(121 / 50) = 3 sweeps, whatever stays held", async () => {
    const t = table({ gate: async (p) => p.held === true });
    seedHeld(t.d, 120);
    t.d.seed({ id: "stop", payload: {}, createdAt: at(T0 - 60 * MIN), nextRetryAt: at(T0 - 29 * MIN) });
    let k = 0;
    while (t.ran.length === 0 && k < 20) await t.sweep(T0 + k++ * HOUR);
    expect(k).toBe(3);
  });

  it("a resume time the gate set itself is kept: it is a send time, not a place in the queue", async () => {
    const resume = at(T0 + 23 * HOUR);
    const t = table({
      gate: async () => {
        t.d.rows.get("paced")!.nextRetryAt = resume;
        return true;
      },
    });
    t.d.seed({ id: "paced", payload: {}, nextRetryAt: at(T0 - MIN) });
    expect((await t.drainOne("paced")).status).toBe("WAITING");
    expect([t.d.rows.get("paced")!.status, t.d.rows.get("paced")!.nextRetryAt, t.d.rows.get("paced")!.claimedUntil]).toEqual(["WAITING", resume, null]);
  });

  it("a held row is claimable again at once (its event kick after the hold lifts is not refused)", async () => {
    let held = true;
    const t = table({ gate: async () => held });
    t.d.seed({ id: "h", payload: {}, nextRetryAt: at(T0 - 35 * MIN) });
    await t.drainOne("h");
    held = false;
    expect((await t.drainOne("h")).status).toBe("COMPLETED");
  });
});

describe("reorder, never add (GD-8617 to GD-8619, GD-8881, GD-8885)", () => {
  // The auditor's pair: A created -55 m, failed its third try, due -47 m; B created and due -50 m.
  const pair = (t: ReturnType<typeof table>, a: P = {}, b: P = {}) => {
    t.d.seed({ id: "A", payload: { subject: "lead", apply: "NURTURING", ...a }, attempts: 3, createdAt: at(T0 - 55 * MIN), nextRetryAt: at(T0 - 47 * MIN) });
    t.d.seed({ id: "B", payload: { subject: "lead", apply: "APPLICATION", ...b }, createdAt: at(T0 - 50 * MIN), nextRetryAt: at(T0 - 50 * MIN) });
  };
  const BOTH = [["with the lookup", true], ["without it", false]] as const;
  const orderOf = (t: ReturnType<typeof table>, lookup: boolean): SubjectOrder | undefined => (lookup ? { olderOpen: t.olderOpen } : undefined);

  it.each(BOTH)("GD-8617: both due: the older request runs first, both in one sweep (%s)", async (_n, lookup) => {
    const t = table();
    pair(t);
    const s = await t.sweep(T0, orderOf(t, lookup));
    expect(t.ran).toEqual(["A", "B"]);
    expect(t.state.get("lead")).toBe("APPLICATION");
    expect([s.candidates, s.completed]).toEqual([2, 2]);
  });

  it("rows created at one instant run in id order, whatever order they were due in", async () => {
    const t = table();
    for (const [i, id] of ["b", "a", "C", "c"].entries()) t.d.seed({ id, payload: {}, createdAt: at(T0 - HOUR), nextRetryAt: at(T0 - 30 * MIN + i) });
    await t.sweep(T0);
    expect(t.ran).toEqual(["C", "a", "b", "c"]);
  });

  it.each(BOTH)("RED-FIRST GD-8881: 50 exhausted rows of B's lead and an unrelated due row X: X and B run in the first sweep (%s)", async (_n, lookup) => {
    const t = table({ mustNeverDrop: false });
    t.d.seed({ id: "X", payload: { subject: "other" }, attempts: 3, createdAt: at(T0 - 180 * MIN), nextRetryAt: at(T0 - 29 * MIN) });
    for (let i = 0; i < 50; i++) {
      t.d.seed({ id: `f${i}`, payload: { subject: "lead", fails: true }, status: "FAILED", attempts: 5, createdAt: at(T0 - 120 * MIN + i), nextRetryAt: at(T0 - MIN) });
    }
    t.d.seed({ id: "B", payload: { subject: "lead", apply: "APPLICATION" }, createdAt: at(T0 - 50 * MIN), nextRetryAt: at(T0 - 50 * MIN) });
    const s = await t.sweep(T0, orderOf(t, lookup));
    expect([t.ran.includes("X"), t.ran.includes("B"), t.ran.length, s.candidates]).toEqual([true, true, 50, 50]);
  });

  it("nothing is added: an older row that isn't among the rows due longest isn't run for a younger one", async () => {
    const t = table();
    pair(t);
    const s = await t.sweep(T0, { olderOpen: t.olderOpen }, 1);
    expect([t.ran, s.candidates, s.waiting]).toEqual([[], 1, 1]); // B is due longest; A is open, so B waits
    await t.sweep(T0 + HOUR, { olderOpen: t.olderOpen }, 1);
    await t.sweep(T0 + 2 * HOUR, { olderOpen: t.olderOpen }, 1);
    expect(t.ran).toEqual(["A", "B"]);
  });

  it("an older row that keeps failing dead-letters on its 5th try, and the younger one then runs in that sweep", async () => {
    const t = table();
    pair(t, { fails: true });
    t.d.rows.get("A")!.attempts = 0;
    for (let k = 0; k < 4; k++) {
      await t.sweep(T0 + k * HOUR, { olderOpen: t.olderOpen });
      expect([t.d.rows.get("A")!.status, t.d.rows.get("B")!.status, t.d.rows.get("B")!.attempts]).toEqual(["PENDING", "WAITING", 0]);
    }
    await t.sweep(T0 + 4 * HOUR, { olderOpen: t.olderOpen });
    expect([t.d.rows.get("A")!.status, t.d.rows.get("B")!.status]).toEqual(["DEAD_LETTER", "COMPLETED"]);
    expect(t.ran).toEqual(["A", "A", "A", "A", "A", "B"]);
  });

  it("an exhausted FAILED older row holds nothing, due or not", async () => {
    for (const due of [-47, 5]) {
      const t = table({ mustNeverDrop: false });
      pair(t, { fails: true });
      Object.assign(t.d.rows.get("A")!, { status: "FAILED", attempts: 7, nextRetryAt: at(T0 + due * MIN) });
      await t.sweep(T0, { olderOpen: t.olderOpen });
      expect(t.d.rows.get("B")!.status).toBe("COMPLETED");
    }
  });

  it("an older row another runner holds, or one not due yet, holds the younger one: it's moved behind and spends no try", async () => {
    for (const older of [{ status: "PROCESSING" as const, claimedUntil: at(T0 + 10 * MIN) }, { status: "PENDING" as const, nextRetryAt: at(T0 + 5 * MIN) }]) {
      const t = table();
      pair(t);
      Object.assign(t.d.rows.get("A")!, older);
      const s = await t.sweep(T0, { olderOpen: t.olderOpen });
      expect([t.ran, s.candidates, s.waiting]).toEqual([[], 1, 1]);
      expect([t.d.rows.get("B")!.status, t.d.rows.get("B")!.attempts, t.d.rows.get("B")!.nextRetryAt]).toEqual(["WAITING", 0, at(T0)]);
    }
  });

  it("an exhausted row that waits for an older one is moved too, and stays exhausted", async () => {
    const t = table({ mustNeverDrop: false });
    pair(t);
    Object.assign(t.d.rows.get("A")!, { nextRetryAt: at(T0 + 5 * MIN) });
    Object.assign(t.d.rows.get("B")!, { status: "FAILED", attempts: 5 });
    await t.sweep(T0, { olderOpen: t.olderOpen });
    expect([t.ran, t.d.rows.get("B")!.status, t.d.rows.get("B")!.nextRetryAt]).toEqual([[], "FAILED", at(T0)]);
  });

  it("RED-FIRST GD-8885: a PROCESSING row without claimedUntil isn't a claim: it holds nothing and is logged once a sweep", async () => {
    const t = table();
    pair(t);
    Object.assign(t.d.rows.get("A")!, { status: "PROCESSING", claimedUntil: null });
    t.d.seed({ id: "C", payload: { subject: "lead" }, createdAt: at(T0 - 40 * MIN), nextRetryAt: at(T0 - 40 * MIN) });
    await t.sweep(T0, { olderOpen: t.olderOpen });
    expect(t.ran).toEqual(["B", "C"]);
    const lines = () => vi.mocked(console.error).mock.calls.filter(([m]) => /intent A is PROCESSING without claimedUntil/.test(String(m))).length;
    expect(lines()).toBe(1);
    t.d.seed({ id: "D", payload: { subject: "lead" }, createdAt: at(T0 - 30 * MIN), nextRetryAt: at(T0 - 30 * MIN) });
    await t.sweep(T0 + HOUR, { olderOpen: t.olderOpen });
    expect([t.ran, lines()]).toEqual([["B", "C", "D"], 2]);
  });

  it("GD-8885: beside a real older row, the row without a claim changes nothing: the younger one waits", async () => {
    const t = table();
    pair(t);
    Object.assign(t.d.rows.get("A")!, { status: "PROCESSING", claimedUntil: null });
    t.d.seed({ id: "A2", payload: { subject: "lead" }, createdAt: at(T0 - 52 * MIN), nextRetryAt: at(T0 + MIN) });
    await t.sweep(T0, { olderOpen: t.olderOpen });
    expect([t.ran, t.d.rows.get("B")!.status]).toEqual([[], "WAITING"]);
  });

  it("50 rows waiting behind an older one never hide other work", async () => {
    const t = table();
    t.d.seed({ id: "A", payload: { subject: "lead" }, status: "PROCESSING", claimedUntil: at(T0 + 100 * HOUR), createdAt: at(T0 - 90 * MIN) });
    for (let i = 0; i < 50; i++) t.d.seed({ id: `b-${i}`, payload: { subject: "lead" }, createdAt: at(T0 - 60 * MIN + i), nextRetryAt: at(T0 - 60 * MIN) });
    t.d.seed({ id: "other", payload: { subject: "x", apply: "done" }, createdAt: at(T0 - 30 * MIN), nextRetryAt: at(T0 - 30 * MIN) });
    await t.sweep(T0, { olderOpen: t.olderOpen });
    await t.sweep(T0 + HOUR, { olderOpen: t.olderOpen });
    expect(t.state.get("x")).toBe("done");
  });

  it("a chain runs oldest first over the sweeps it takes", async () => {
    const t = table();
    // Created 0..7, due in the reverse order: the rows due longest are the youngest, so they wait and rotate.
    for (let i = 0; i < 8; i++) t.d.seed({ id: `c${i}`, payload: { subject: "lead", apply: `v${i}` }, createdAt: at(T0 - 60 * MIN + i * 1000), nextRetryAt: at(T0 - MIN - i * 1000) });
    for (let k = 0; k < 10 && t.ran.length < 8; k++) expect((await t.sweep(T0 + k * HOUR, { olderOpen: t.olderOpen }, 3)).candidates).toBeLessThanOrEqual(3);
    expect(t.ran).toEqual(["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"]);
    expect(t.state.get("lead")).toBe("v7");
  });

  it("the older rows can't be read: the row waits and is moved (unknown is not 'none'), with one log line", async () => {
    const t = table();
    pair(t);
    t.d.rows.delete("A");
    await t.sweep(T0, { olderOpen: async () => { throw new Error("read failed"); } });
    expect([t.ran, t.d.rows.get("B")!.status, t.d.rows.get("B")!.nextRetryAt]).toEqual([[], "WAITING", at(T0)]);
    expect(vi.mocked(console.error).mock.calls.map(([m]) => String(m))).toEqual([expect.stringContaining("intent B; it waits for the next sweep: read failed")]);
  });

  it("the lookup is one read per row, made just before that row runs", async () => {
    const t = table();
    pair(t);
    const log: string[] = [];
    await t.sweep(T0, { olderOpen: async (id) => { log.push(`read ${id} after ${t.ran.join("")}`); return t.olderOpen(id); } });
    expect(log).toEqual(["read A after ", "read B after A"]);
  });
});

/** mulberry32: a seeded random sequence, so a failure names its queue. */
function random(seed: number) {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let x = Math.imul(a ^ (a >>> 15), 1 | a);
    x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
    return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
  };
}

describe("random queues, 300 hourly sweeps each", () => {
  const TAKE = 10;
  type Row = { id: string; subject?: string; tries: number; created: number; due: number; sweep: number };
  /** Rows by the sweep they arrive before: a burst at the start, then a trickle. A row succeeds on try `tries` (9 = never). */
  const queue = (seed: number, subjects: number, perHour: number): Row[] => {
    const r = random(seed);
    const rows: Row[] = [];
    for (let k = 0; k < 300; k++) {
      const n = k === 0 ? 40 + Math.floor(r() * 80) : k < 260 ? Math.floor(r() * (perHour + 1)) : 0;
      for (let i = 0; i < n; i++) {
        const created = T0 + k * HOUR - 1 - Math.floor(r() * (k === 0 ? 72 * HOUR : HOUR - 1));
        rows.push({
          id: `r${k}-${i}`, sweep: k, created, due: Math.min(created + Math.floor(r() * 3) * 20 * MIN, T0 + k * HOUR - 1), // before the sweep: a row moved behind is due at its instant
          ...(r() < 0.6 ? { subject: `s${Math.floor(r() * subjects)}` } : {}),
          tries: r() < 0.55 ? 1 : r() < 0.6 ? 2 + Math.floor(r() * 3) : 9,
        });
      }
    }
    return rows;
  };

  /** Runs one queue; returns each row's sweeps and every sweep's tries. */
  async function run(rows: Row[], how: "v0.4.0" | "plain" | "wait", mustNeverDrop: boolean) {
    const t = table();
    const byId = new Map(rows.map((r) => [r.id, r]));
    const firstRun = new Map<string, number>();
    const early: string[] = [];
    const late: string[] = [];
    const takeBy = new Map<string, number>();
    const seenAt = (id: string, k: number) => {
      if (k > (takeBy.get(id) ?? k)) late.push(id);
      takeBy.delete(id); // taken once: from here on it goes behind, and its place is counted again
    };
    let max = 0;
    let twice = 0;
    for (let k = 0; k < 300; k++) {
      const now = T0 + k * HOUR;
      vi.setSystemTime(at(now));
      for (const r of rows) if (r.sweep === k) t.d.seed({ id: r.id, payload: { subject: r.subject }, createdAt: at(r.created), nextRetryAt: at(r.due) });
      // Every due row's place in the queue says the last sweep that may take it: the rows due before it, TAKE a sweep.
      const due = [...t.d.rows.values()].filter((r) => CLAIMABLE.includes(r.status) && r.nextRetryAt.getTime() <= now);
      due.sort((a, b) => a.nextRetryAt.getTime() - b.nextRetryAt.getTime() || a.createdAt.getTime() - b.createdAt.getTime());
      for (const [i, r] of due.entries()) if (!takeBy.has(r.id)) takeBy.set(r.id, k + Math.floor(i / TAKE));
      const tried: string[] = [];
      const drainOne = async (id: string) => {
        tried.push(id);
        seenAt(id, k);
        if (!firstRun.has(id)) firstRun.set(id, k);
        if (how === "wait" && (await t.olderOpen(id)).some((o) => o.status !== "FAILED")) early.push(id);
        return drainBulkOp({
          delegate: t.d, intentId: id, mustNeverDrop, selectItems: () => [1],
          processItem: async (_i, _n, ctx) => {
            if (ctx.attempt < byId.get(id)!.tries) throw new BulkOpTransientError("not yet");
          },
        });
      };
      const where = { status: { in: CLAIMABLE }, nextRetryAt: { lte: at(now) } };
      if (how === "v0.4.0") {
        // v0.4.0's loop: the rows due longest, run in that order.
        for (const c of await t.d.findMany({ where, orderBy: [{ nextRetryAt: "asc" }, { createdAt: "asc" }], take: TAKE })) await drainOne(c.id);
      } else {
        const s = await drainBulkOpBatch({ delegate: t.d, where, scanLimit: TAKE, drainOne, ...(how === "wait" ? { subjectOrder: { olderOpen: (id) => { seenAt(id, k); return t.olderOpen(id); } } } : {}) });
        max = Math.max(max, s.candidates);
      }
      max = Math.max(max, tried.length);
      twice += tried.length - new Set(tried).size;
      // Ended rows leave the fake, or 300 sweeps scan them all.
      for (const r of [...t.d.rows.values()]) if (["COMPLETED", "DEAD_LETTER"].includes(r.status)) t.d.rows.delete(r.id);
    }
    return { firstRun, early, late, max, twice, open: t.d.rows.size };
  }

  it.each([[1, true], [2, true], [3, false], [4, false]])("queue %i, must-never-drop %s: every row first runs in the sweep v0.4.0 ran it in; no row twice, never more than the take", async (seed, mustNeverDrop) => {
    const rows = queue(seed, 6, 8);
    const [before, after] = [await run(rows, "v0.4.0", mustNeverDrop), await run(rows, "plain", mustNeverDrop)];
    expect([after.max, after.twice, after.late]).toEqual([TAKE, 0, []]);
    expect(Object.fromEntries(after.firstRun)).toEqual(Object.fromEntries(before.firstRun));
  }, 60_000);

  it.each([[11, 30, 4], [12, 30, 4], [13, 6, 4], [14, 6, 8]])("RED-FIRST: queue %i with the lookup (%i subjects, up to %i new rows an hour): no row runs while an older one of its subject is open; every row is taken by its place in the queue; no row twice, never more than the take", async (seed, subjects, perHour) => {
    const rows = queue(seed, subjects, perHour);
    const [before, after] = [await run(rows, "v0.4.0", true), await run(rows, "wait", true)];
    expect([after.early, after.late, after.max, after.twice]).toEqual([[], [], TAKE, 0]);
    // Every row ends, unless so many failing requests share so few subjects that they can't end one after another (13, 14).
    if (subjects === 30) expect(after.open).toBe(0);
    const extra = rows.filter((r) => !r.subject).map((r) => (after.firstRun.get(r.id) ?? 300) - (before.firstRun.get(r.id) ?? 300));
    console.info(`queue ${seed}: rows ${rows.length}, open at the end ${before.open} -> ${after.open}, rows without a subject ${extra.length}: later than v0.4.0 ${extra.filter((n) => n > 0).length}, most ${Math.max(...extra)}, sooner ${extra.filter((n) => n < 0).length}`);
  }, 60_000);
});

describe("the mixed failing and new model (AUDIT 500 Q3)", () => {
  it("2,557 failing rows and 5 new ones an hour for 300 sweeps: everything new is served, max wait at most 56 sweeps", async () => {
    // Ids only, no claims: the selection and the package's backoff, as the auditor's model.mjs.
    const d = new FakeDelegate();
    const seedOld = (i: number) => d.seed({ id: `old-${i}`, payload: { subject: `s${i}` }, createdAt: at(T0 - 72 * HOUR + i * 1000), nextRetryAt: at(T0 - 120 * MIN) });
    for (let i = 0; i < 2557; i++) seedOld(i);
    let maxWait = 0;
    let served = 0;
    let dead = 0;
    for (let k = 0; k < 300; k++) {
      const now = T0 + k * HOUR;
      for (let j = 0; j < 5; j++) d.seed({ id: `new-${k}-${j}`, payload: { k }, createdAt: at(now - 50 * MIN + j), nextRetryAt: at(now - 50 * MIN) });
      vi.setSystemTime(at(now));
      await drainBulkOpBatch({
        delegate: d,
        where: { status: { in: CLAIMABLE }, nextRetryAt: { lte: at(now) } },
        subjectOrder: { olderOpen: async () => [] },
        drainOne: async (id) => {
          const row = d.rows.get(id)!;
          if (id.startsWith("new")) {
            served++;
            maxWait = Math.max(maxWait, k - (row.payload as { k: number }).k);
            d.rows.delete(id);
            return { status: "COMPLETED", processed: 1, succeeded: 1, failed: 0 };
          }
          row.attempts++;
          if (row.attempts >= 5) {
            dead++;
            d.rows.delete(id);
            return { status: "DEAD_LETTER", processed: 1, succeeded: 0, failed: 1 };
          }
          row.nextRetryAt = at(now + Math.min(30_000 * 2 ** (row.attempts - 1), 480_000));
          return { status: "PENDING", processed: 1, succeeded: 0, failed: 1 };
        },
      });
    }
    expect([served, dead]).toEqual([1500, 2557]);
    expect(maxWait).toBeLessThanOrEqual(56);
  }, 60_000);
});
