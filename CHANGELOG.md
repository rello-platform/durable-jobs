# Changelog

All notable changes to `@rello-platform/durable-jobs`.

## v0.7.0

**A row that keeps killing its run goes behind the others, and a list that isn't a list fails like any bad payload** (Platform KA 5794; AUDIT 500 GD-8933). Use this version, not v0.6.0.

### Changed

- **`resetStaleClaims` gives a recovered row that is due `nextRetryAt` = that call's `now`.** Before, it kept its old due time, so it was among the first `scanLimit` rows again every hour, and `scanLimit` such rows hid every other row for good. A later time (a gate's) stands. It now makes two `updateMany` calls, so a delegate that checks write shapes must learn the first one (`nextRetryAt: { lte }` in `where`, `nextRetryAt` in `data`); Rello's voicemail delegate is one. A sweep that reads its clock after the reset still runs a recovered row in that sweep when no more than `scanLimit` rows are due.
- **`drainBulkOp` treats items that aren't a list (or `null`/`undefined`, still `EMPTY`) like a `selectItems` that threw:** the row takes the failure ladder with a message naming the intent and the type found, never the payload. Before, a string there threw out of the drain and left the row claimed.

### Limits (what v0.6.0 said, stated in full)

- A `FAILED` (exhausted) row is still tried every hour, as on v0.3.0, and nothing waits for it, because waiting for a row that may never succeed would hold a user's change for ever. So an exhausted older request that succeeds on a later try can land after a newer one, and this version adds one more way there: more than `scanLimit` rows due in that table.
- A row is taken within `ceil(place / scanLimit)` sweeps, where its place counts the rows due before it, the rows due at the same instant that are older, and any row that comes free later still due before it. It is a bound on being taken, not on finishing. An expired claim that `resetStaleClaims` recovers no longer comes free ahead of anything: a due one goes behind.
- A row that waits for an older one waits as long as that row's own due time, which can be a day away.

## v0.6.0

**Reorder, never add: a sweep's rows are the ones due longest, run oldest first** (Platform KA 5752; AUDIT 500 GD-8881 to GD-8885). Use this version, not v0.4.0 or v0.5.0. v0.5.0's `subjectOrder` pulled a row's older rows into the sweep, and each one spent a place: 50 exhausted rows of one lead could use every place of every sweep, so an unrelated due row never ran.

### Changed

- **`drainBulkOpBatch` takes the `scanLimit` rows due longest, exactly as v0.4.0, and runs them oldest `createdAt` first (`id` breaks a tie).** Nothing else takes a place, and nothing is tried twice in a sweep. Requests made one after the other run in that order whenever both are in the sweep. The `select` now asks for `createdAt` too.
- **`subjectOrder` is `{ olderOpen }` only (breaking for v0.5.0's callers; `whenOlderStaysOpen` and `due` are gone).** `olderOpen(id)` is read once per row, just before it runs. While an older row is open the row waits: WAITING, due now, no try spent, behind the due rows. Every row that waits is moved. Nothing waits for an exhausted `FAILED` row. An unreadable answer means the row waits, with one log line. Work that must never be held back passes no `subjectOrder`: the order inside the sweep is all it needs.
- A `PROCESSING` older row without a `claimedUntil` isn't a running claim: nothing waits for it, and it is logged once a sweep.
- `candidates` is the number of rows selected again, as in v0.4.0.

### Limits

- With more than `scanLimit` rows due, a row can run in a sweep before an older one of its subject that is due later than the rows taken (a table with `subjectOrder` waits instead).
- A row that waits uses a place in the sweep it is taken in. A row is still taken within `ceil(its place among the due rows / scanLimit)` sweeps, but a table where many failing requests share a few subjects drains more slowly than on v0.4.0.
- A plain hold by a `gate` still counts a try unless the gate gives it back (as in every version: the claim counts it).

Held rows rotate as in v0.5.0. The claim, its TTL, the try counts and the backoff are unchanged.

## v0.5.0

**Held rows rotate, and a subject's requests keep their order in the batch sweep** (Platform KA 5650; AUDIT 500 GD-8616, GD-8617, GD-8618, GD-8619). Use this version, not v0.4.0: v0.4.0's due order alone has both faults below.

### Changed

- **A row a `gate` releases to WAITING (unmet, or the gate threw) gets `nextRetryAt` = the claim's instant** (it kept its due time). Under v0.4.0's due order, 50 held rows with older due times took every place of every sweep, so a runnable row due later never ran. Now held rows go behind the due work: with H held rows, a runnable one is taken within `ceil((H + 1) / scanLimit)` sweeps, plus the rows due before it. The row stays claimable at once, so a kick after the hold lifts still works. **A gate that writes a later `nextRetryAt` itself (a resume time) keeps it.** The write is `updateMany({ where: { id, status: "PROCESSING", nextRetryAt: { lte } } })`, then the old write if that changed 0 rows: a hand-written delegate behind a gate must accept both.
- `drainBulkOpBatch`'s `candidates` counts the rows the sweep looked at: drained, or put behind an older row. Without `subjectOrder` that is the number selected, as before.

### Added

- **`drainBulkOpBatch({ subjectOrder: { olderOpen, whenOlderStaysOpen } })`**, opt-in. Before a candidate is drained, the consumer's `olderOpen(id)` names the older-created open rows for the same subject; the due ones are drained first, oldest first, in the same sweep. If one is still open after that, `"wait"` puts the younger row behind (WAITING, due now, no try spent) until the older one ends, and `"go"` drains it anyway (v0.3.0's behaviour, for work that must not be held back). An exhausted FAILED row is tried first and never waited for. A failed read counts as unknown: a `"wait"` row waits, a `"go"` row runs. One sweep still tries at most `scanLimit` rows.
- Types `SubjectOrder` and `OlderOpenRow`.

The claim, the claim TTL, the try counts, the backoff and the candidate order are unchanged. Without `subjectOrder`, only the gate release differs from v0.4.0.

## v0.4.0

**The batch sweep takes due rows by `nextRetryAt`, then `createdAt`** (Platform KA 5453 unit C, ruled 2026-12-20).

### Changed

- **`drainBulkOpBatch` orders its candidates `[{ nextRetryAt: "asc" }, { createdAt: "asc" }]`** (was `{ createdAt: "asc" }`). A failed row keeps its `createdAt`, so under the old order a group of old rows that fail on every try took all `scanLimit` (50) places on every sweep, and a newer due row waited behind them until they left the queue (Rello's hub: 2,557 `PendingSignalBatch` rows held every place of the hourly sweep). Now the row due longest goes first, the older row breaks a tie, and a row that just failed (`nextRetryAt = now + backoff`) goes to the back. The `where`, the `take` (50) and the claim are unchanged. A consumer's `(status, nextRetryAt)` index serves the new order.
- **Limit, stated:** the order only helps a newer row that is due before the failing rows are due again. With the 8-minute backoff cap and an hourly sweep, a group of failing rows is due again 8 minutes after it ran, so a row that becomes due later than that still waits for the group to rotate through (about `group size ÷ 50` sweeps), where before it waited until the group left the queue. Measured on a real Postgres through Rello's backstop (old rows fail on every try and dead-letter after 5, as the signal-batch drain does; one sweep an hour), the sweep in which the new row runs, v0.3.0 → v0.4.0: old rows just failed and due after the new row, 60 old rows: not in sweep 1 (later sweeps not counted) → sweep 1; 2,557 old rows: sweep 103 → sweep 1. Old rows overdue before the new row was due: 60 → sweep 6 → sweep 2; 2,557 → sweep 256 → sweep 52.

### Testing entry

- **`FakeDelegate.findMany` honours `orderBy`** (one `{ field: "asc" | "desc" }` or an array of them; NULLs last under asc, first under desc, as Postgres). It used to sort by `createdAt` and ignore the caller's order, so a test on the fake could not see the order `drainBulkOpBatch` asks for. With no `orderBy` it still sorts by `createdAt`. An unsupported direction throws.

## v0.1.1

Ergonomics pass — five gaps the two proof consumers (Newsletter-Studio import + the Rello scale harness) surfaced while wiring v0.1.0. **All changes are backward-compatible: every v0.1.0 call site compiles unchanged against v0.1.1.**

### Added

- **`./testing` subpath export** — `@rello-platform/durable-jobs/testing` now exposes the in-memory test helpers (compiled to `dist/testing/`):
  - `FakeDelegate`, `FakeDlqDelegate` — the in-memory `BulkOpDelegate` / DLQ-table stubs (relocated from the private `src/__test-helpers__/` into the public `src/testing/`).
  - `TrackingDelegate` — wraps any `BulkOpDelegate` and tallies per-method DB IO (`.counts` → `writes`/`total` + per-method counts).
  - `assertBulkEndpointScales` — sweeps an enqueue closure across a range of item counts and asserts request-path **writes** stay bounded (never grow with N) — the Rello scale-harness contract. Catches a per-item INSERT loop leaking back into the handler.
- **`asBulkOpDelegate(prisma.x)`** — typed identity cast-helper for the structural delegate boundary, so consumers can write `delegate: asBulkOpDelegate(prisma.model)` instead of `as unknown as BulkOpDelegate`.
- **`DispatchDrainByIdArgs` / `DispatchDrainThunkArgs`** types + **`DrainChunkRange`** type exported.

### Changed (backward-compatible)

1. **`dispatchDrain` accepts a pre-bound trigger thunk.** New overload: `dispatchDrain({ trigger: () => tasks.trigger<typeof task>(task.id, payload) })`. The v0.1.0 callback form's `trigger: (taskId, payload) => …` collided with the SDK's typed `tasks.trigger<typeof task>(literalId, …)` (literal-task-id vs widened `string` → TS2345). The thunk form lets a consumer pre-bind the fully-typed call. The v0.1.0 `{ trigger, taskId, payload }` form is unchanged and still works (disambiguated by argument SHAPE — presence of `taskId` + `payload` — not by function arity, so a `vi.fn()` mock with `.length === 0` is no longer misread).

2. **`BulkOpIntent<TExtra = {}>` is now generic.** Consumers type their business columns — `BulkOpIntent<{ batchId: string; userId: string }>` — so reading them off a threaded `intent` compiles without `intent as {...}`. The default param `{}` keeps every v0.1.0 `BulkOpIntent` reference identical.

3. **A real Prisma delegate is assignable to `BulkOpDelegate` without `as unknown as`.** The delegate method return types are now `PromiseLike<T>` (not `Promise<T>`), so Prisma's awaitable-but-not-a-Promise `Prisma__ModelClient<T>` thenable fits; method-syntax members are checked bivariantly so Prisma's narrower model-specific arg types are accepted at the structural boundary. The supported delegate shape is documented inline in `src/types.ts`.

4. **The claimed `intent` is threaded to `onChunk` / `onComplete`.** `onChunk(results, range, intent)` and `onComplete(results, intent)` now receive the already-loaded, claimed intent as an appended argument, so consumers resolve their progress key (e.g. `intent.batchId`) WITHOUT an extra PK read per chunk. Appending the arg is type-compatible — a v0.1.0 `(results, range) => …` / `(results) => …` callback that ignores it still compiles.

### Internal

- Test helpers moved `src/__test-helpers__/` → `src/testing/`; the three in-repo test files updated to the new import path.
- `tsconfig.json` no longer excludes the (now-removed) `__test-helpers__` dir; `src/testing/` non-test files compile into `dist/testing/`.
- 20 new tests (86 total, all green).

## v0.1.0

Initial release. Runtime-agnostic durable bulk-operation primitive — idempotent + coalescing enqueue, atomic-claim + chunked off-request drain with claim-TTL crash-recovery, atomic progress, reconciling health-typed status, DLQ ladder, dual-dispatch + env-parity. The blessed bulk/at-scale shape (PFP `RelloSyncQueue` gold-standard + HH BYOL reference, unified).
