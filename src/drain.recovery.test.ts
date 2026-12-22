/**
 * A row that can't be drained, and the row a sweep recovers (Platform KA 5794; AUDIT 500 GD-8933).
 *
 * A sweep takes the rows due longest. A row whose drain THROWS stays PROCESSING; the stale-claim reset made it PENDING with
 * its OLD due time, so it was among the first rows again every hour, and `scanLimit` such rows hid every other row for good.
 *
 * Mutations that must go red: "no-array-check"; "reset-keeps-due-time"; "reset-moves-a-future-time"; "null-is-an-error".
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { drainBulkOp, drainBulkOpBatch, resetStaleClaims } from "./drain.js";
import { FakeDelegate } from "./testing/fake-delegate.js";

const T0 = Date.parse("2026-12-22T10:17:00Z");
const MIN = 60_000;
const HOUR = 60 * MIN;
const at = (ms: number) => new Date(ms);
const CLAIMABLE = ["PENDING", "WAITING", "FAILED"];

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"], now: T0 });
  vi.spyOn(console, "warn").mockImplementation(() => {});
  vi.spyOn(console, "error").mockImplementation(() => {});
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

/** The consumer's hourly pass: the reset first, then a sweep that reads its clock after it. */
async function pass(d: FakeDelegate, ms: number, drainOne: (id: string) => ReturnType<typeof drainBulkOp>) {
  vi.setSystemTime(at(ms));
  await resetStaleClaims({ delegate: d });
  return drainBulkOpBatch({ delegate: d, where: { status: { in: CLAIMABLE }, nextRetryAt: { lte: new Date() } }, drainOne });
}

/** A real drain of one row, over the items its payload stores. */
const realDrain = (d: FakeDelegate, ran: string[]) => (id: string) =>
  drainBulkOp<{ items: unknown }, unknown, void>({
    delegate: d,
    intentId: id,
    selectItems: (p) => p.items as unknown[],
    processItem: async () => void ran.push(id),
  });

const seedFifty = (d: FakeDelegate, payload: unknown) => {
  for (let i = 0; i < 50; i++) d.seed({ id: `bad-${String(i).padStart(2, "0")}`, payload, createdAt: at(T0 - 35 * MIN), nextRetryAt: at(T0 - 35 * MIN) });
};
const seedOrdinary = (d: FakeDelegate, payload: unknown = { items: ["a"] }) =>
  d.seed({ id: "ordinary", payload, createdAt: at(T0 - 60 * MIN), nextRetryAt: at(T0 - 29 * MIN) });

describe("rows that can't be drained never hide the others (GD-8933)", () => {
  it("RED-FIRST: 50 rows whose stored list is a string, and one ordinary row due later, 300 sweeps: it runs by the second", async () => {
    const d = new FakeDelegate();
    seedFifty(d, { items: "not-a-list" });
    seedOrdinary(d);
    const ran: string[] = [];
    let ranAt: number | undefined;
    for (let k = 0; k < 300; k++) {
      await pass(d, T0 + k * HOUR, realDrain(d, ran));
      if (ran.includes("ordinary")) ranAt ??= k + 1;
    }
    expect(ranAt).toBeLessThanOrEqual(2);
    expect(d.rows.get("ordinary")!.status).toBe("COMPLETED");
    expect([...d.rows.values()].filter((r) => r.status === "PROCESSING")).toEqual([]);
  }, 60_000);

  it("RED-FIRST: 50 rows whose drain throws every time, claimed, and one ordinary row due later: it runs by the second", async () => {
    const d = new FakeDelegate();
    seedFifty(d, { items: ["a"] });
    seedOrdinary(d);
    const ran: string[] = [];
    let ranAt: number | undefined;
    const real = realDrain(d, ran);
    const drainOne = async (id: string) => {
      if (!id.startsWith("bad")) return real(id);
      // As a drain that dies after its claim leaves the row.
      await d.updateMany({ where: { id }, data: { status: "PROCESSING", claimedUntil: at(Date.now() + 15 * MIN), attempts: { increment: 1 } } });
      throw new Error("the run died");
    };
    for (let k = 0; k < 300; k++) {
      await pass(d, T0 + k * HOUR, drainOne);
      if (ran.includes("ordinary")) ranAt ??= k + 1;
    }
    expect(ranAt).toBeLessThanOrEqual(2);
  }, 60_000);

  it.each([
    ["a string", "Jordan Rivera", "string"],
    ["a number", 42, "number"],
    ["an object", { name: "Jordan Rivera" }, "object"],
  ])("items stored as %s: the row takes the failure ladder, names its type, never the payload", async (_what, items, type) => {
    const d = new FakeDelegate();
    d.seed({ id: "one", payload: { items }, nextRetryAt: at(T0) });
    const ran: string[] = [];
    const res = await realDrain(d, ran)("one");
    expect(res.status).toBe("PENDING");
    expect(ran).toEqual([]);
    const row = d.rows.get("one")!;
    expect([row.status, row.claimedUntil, row.attempts, row.nextRetryAt.getTime() > T0]).toEqual(["PENDING", null, 1, true]);
    expect(row.lastError).toContain("intent one");
    expect(row.lastError).toContain(type);
    expect(row.lastError).not.toContain("Jordan");
  });

  it.each([["null", null], ["undefined", undefined]])("items %s stay no items: EMPTY", async (_what, items) => {
    const d = new FakeDelegate();
    d.seed({ id: "one", payload: { items }, nextRetryAt: at(T0) });
    expect((await realDrain(d, [])("one")).status).toBe("EMPTY");
    expect(d.rows.get("one")!.status).toBe("EMPTY");
  });
});

describe("a recovered row goes behind (GD-8933)", () => {
  const stale = { status: "PROCESSING" as const, claimedUntil: at(T0 - MIN) };

  it("RED-FIRST: a recovered row that is due is due now; a later time written by a gate stands; each counted once", async () => {
    const d = new FakeDelegate();
    d.seed({ id: "due", ...stale, nextRetryAt: at(T0 - 40 * MIN) });
    d.seed({ id: "due-now", ...stale, nextRetryAt: at(T0) });
    d.seed({ id: "later", ...stale, nextRetryAt: at(T0 + 24 * HOUR) });
    d.seed({ id: "live", status: "PROCESSING", claimedUntil: at(T0 + MIN), nextRetryAt: at(T0 - 40 * MIN) });
    expect(await resetStaleClaims({ delegate: d })).toEqual({ recovered: 3 });
    const due = (id: string) => d.rows.get(id)!.nextRetryAt.getTime() - T0;
    expect([due("due"), due("due-now"), due("later"), due("live")]).toEqual([0, 0, 24 * HOUR, -40 * MIN]);
    expect(["due", "due-now", "later", "live"].map((id) => d.rows.get(id)!.status)).toEqual(["PENDING", "PENDING", "PENDING", "PROCESSING"]);
  });

  it("with no more than 50 due, a recovered row is drained in that same pass", async () => {
    const d = new FakeDelegate();
    for (let i = 0; i < 49; i++) d.seed({ id: `other-${i}`, payload: { items: ["a"] }, nextRetryAt: at(T0 - 20 * MIN) });
    d.seed({ id: "recovered", payload: { items: ["a"] }, ...stale, nextRetryAt: at(T0 - 40 * MIN) });
    const ran: string[] = [];
    const res = await pass(d, T0, realDrain(d, ran));
    expect(ran).toContain("recovered");
    expect([res.candidates, res.completed]).toEqual([50, 50]);
  });
});
