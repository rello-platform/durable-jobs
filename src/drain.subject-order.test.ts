/**
 * v0.5.0 (Platform KA 5650; AUDIT 500 GD-8616, GD-8617, GD-8618, GD-8619): the batch sweep under the due order.
 *   - HELD ROWS ROTATE: a row a gate releases to WAITING goes behind the rows due before the release.
 *   - SUBJECT ORDER: an older open row for the same subject is attempted first; a "wait" table's younger row runs only
 *     once no older one is open, a "go" table's runs after the older one's attempt (v0.3.0's order).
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
    const now = Date.now();
    return [...d.rows.values()]
      .filter(
        (r) =>
          r.id !== id &&
          ["PENDING", "WAITING", "PROCESSING", "FAILED"].includes(r.status) &&
          r.createdAt < me.createdAt &&
          (r.payload as P).subject !== undefined &&
          (r.payload as P).subject === (me.payload as P).subject,
      )
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime())
      .map((r) => ({ id: r.id, status: r.status, due: r.status !== "PROCESSING" && r.nextRetryAt.getTime() <= now }));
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

describe("subject order (GD-8617, GD-8618, GD-8619)", () => {
  // The auditor's pair: A created -55 m, failed its third try, due -47 m; B created and due -50 m.
  const pair = (t: ReturnType<typeof table>, a: P = {}, b: P = {}) => {
    t.d.seed({ id: "A", payload: { subject: "lead", apply: "NURTURING", ...a }, attempts: 3, createdAt: at(T0 - 55 * MIN), nextRetryAt: at(T0 - 47 * MIN) });
    t.d.seed({ id: "B", payload: { subject: "lead", apply: "APPLICATION", ...b }, createdAt: at(T0 - 50 * MIN), nextRetryAt: at(T0 - 50 * MIN) });
  };

  it.each(["wait", "go"] as const)("RED-FIRST GD-8617: the older request is applied first, both in one sweep (%s)", async (whenOlderStaysOpen) => {
    const t = table();
    pair(t);
    const s = await t.sweep(T0, { olderOpen: t.olderOpen, whenOlderStaysOpen });
    expect(t.ran).toEqual(["A", "B"]);
    expect(t.state.get("lead")).toBe("APPLICATION");
    expect([s.candidates, s.completed]).toEqual([2, 2]);
  });

  it("control: without subjectOrder the due order decides (B, then A)", async () => {
    const t = table();
    pair(t);
    await t.sweep(T0);
    expect(t.ran).toEqual(["B", "A"]);
  });

  it("wait: an older row that keeps failing dead-letters on its 5th try, and the younger one then runs in that sweep", async () => {
    const t = table();
    pair(t, { fails: true });
    t.d.rows.get("A")!.attempts = 0;
    const order: SubjectOrder = { olderOpen: t.olderOpen, whenOlderStaysOpen: "wait" };
    for (let k = 0; k < 4; k++) {
      await t.sweep(T0 + k * HOUR, order);
      expect([t.d.rows.get("A")!.status, t.d.rows.get("B")!.status, t.d.rows.get("B")!.attempts]).toEqual(["PENDING", "WAITING", 0]);
    }
    await t.sweep(T0 + 4 * HOUR, order);
    expect([t.d.rows.get("A")!.status, t.d.rows.get("B")!.status]).toEqual(["DEAD_LETTER", "COMPLETED"]);
    expect(t.ran).toEqual(["A", "A", "A", "A", "A", "B"]);
  });

  it("wait: an exhausted FAILED older row (a table without mustNeverDrop) is tried first and never waited for", async () => {
    const t = table({ mustNeverDrop: false });
    pair(t, { fails: true });
    Object.assign(t.d.rows.get("A")!, { status: "FAILED", attempts: 7 });
    await t.sweep(T0, { olderOpen: t.olderOpen, whenOlderStaysOpen: "wait" });
    expect(t.ran).toEqual(["A", "B"]);
    expect(t.d.rows.get("B")!.status).toBe("COMPLETED");
  });

  it("wait: an older row another runner holds (PROCESSING), or one not due yet, holds the younger one; it spends no try", async () => {
    for (const older of [{ status: "PROCESSING" as const, claimedUntil: at(T0 + 10 * MIN) }, { status: "PENDING" as const, nextRetryAt: at(T0 + 5 * MIN) }]) {
      const t = table();
      pair(t);
      Object.assign(t.d.rows.get("A")!, older);
      const s = await t.sweep(T0, { olderOpen: t.olderOpen, whenOlderStaysOpen: "wait" });
      expect(t.ran).toEqual([]);
      expect(s.waiting).toBe(1);
      expect([t.d.rows.get("B")!.status, t.d.rows.get("B")!.attempts, t.d.rows.get("B")!.nextRetryAt]).toEqual(["WAITING", 0, at(T0)]);
    }
  });

  it("go: the younger row runs in the same sweep when the older one fails, is held or isn't due (v0.3.0; nothing is withheld)", async () => {
    for (const [a, over] of [[{ fails: true }, {}], [{ held: true }, {}], [{}, { nextRetryAt: at(T0 + 5 * MIN) }]] as Array<[P, object]>) {
      const t = table({ gate: async (p) => p.held === true });
      pair(t, a);
      Object.assign(t.d.rows.get("A")!, over);
      await t.sweep(T0, { olderOpen: t.olderOpen, whenOlderStaysOpen: "go" });
      expect(t.d.rows.get("B")!.status).toBe("COMPLETED");
    }
  });

  it("wait: rows waiting behind an older one rotate too: 50 of them never hide other work", async () => {
    const t = table();
    t.d.seed({ id: "A", payload: { subject: "lead" }, status: "PROCESSING", claimedUntil: at(T0 + 100 * HOUR), createdAt: at(T0 - 90 * MIN) });
    for (let i = 0; i < 50; i++) t.d.seed({ id: `b-${i}`, payload: { subject: "lead" }, createdAt: at(T0 - 60 * MIN + i), nextRetryAt: at(T0 - 60 * MIN) });
    t.d.seed({ id: "other", payload: { subject: "x", apply: "done" }, createdAt: at(T0 - 30 * MIN), nextRetryAt: at(T0 - 30 * MIN) });
    const order: SubjectOrder = { olderOpen: t.olderOpen, whenOlderStaysOpen: "wait" };
    await t.sweep(T0, order);
    await t.sweep(T0 + HOUR, order);
    expect(t.state.get("x")).toBe("done");
  });

  it("a chain is applied oldest first, and one sweep still tries at most scanLimit rows", async () => {
    const t = table();
    // Created 0..7, due in the reverse order.
    for (let i = 0; i < 8; i++) t.d.seed({ id: `c${i}`, payload: { subject: "lead", apply: `v${i}` }, createdAt: at(T0 - 60 * MIN + i * 1000), nextRetryAt: at(T0 - MIN - i * 1000) });
    const order: SubjectOrder = { olderOpen: t.olderOpen, whenOlderStaysOpen: "wait" };
    const s = await t.sweep(T0, order, 3);
    expect([t.ran, s.candidates]).toEqual([["c0", "c1", "c2"], 3]);
    await t.sweep(T0 + HOUR, order, 3);
    await t.sweep(T0 + 2 * HOUR, order, 3);
    expect(t.ran).toEqual(["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"]);
    expect(t.state.get("lead")).toBe("v7");
  });

  it("the older rows can't be read: a wait table's row waits (unknown is not 'none'), a go table's row runs", async () => {
    for (const [whenOlderStaysOpen, status] of [["wait", "WAITING"], ["go", "COMPLETED"]] as const) {
      const t = table();
      pair(t);
      t.d.rows.delete("A");
      await t.sweep(T0, { olderOpen: async () => { throw new Error("read failed"); }, whenOlderStaysOpen });
      expect(t.d.rows.get("B")!.status).toBe(status);
    }
  });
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
        subjectOrder: { olderOpen: async () => [], whenOlderStaysOpen: "wait" },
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
