import { afterEach, describe, expect, it, jest } from "bun:test"
import type { EventListOutput, FlowcoreEvent } from "@flowcore/sdk"
import { TimeUuid } from "@flowcore/time-uuid"
import { FlowcoreDataPump, type FlowcoreDataPumpOptions } from "../../src/data-pump/data-pump.ts"
import { FlowcoreDataSource } from "../../src/data-pump/data-source.ts"
import type { FlowcoreDataPumpState } from "../../src/data-pump/types.ts"

const auth = { apiKey: "fc_test_secret" }
const base = Date.parse("2026-12-15T08:22:27Z")
const pumps: FlowcoreDataPump[] = []
afterEach(() => {
  for (const pump of pumps.splice(0)) pump.stop()
  jest.useRealTimers()
})

function row(ms: number, eventType = "a", node = 1, ticks = 0): FlowcoreEvent {
  const date = new Date(ms)
  return {
    eventId: TimeUuid.fromDate(date, ticks, Buffer.alloc(6, node), Buffer.alloc(2, 1)).toString(),
    timeBucket: date.toISOString().replace(/\D/g, "").slice(0, 10) + "0000",
    tenant: "tenant",
    flowType: "flow",
    dataCoreId: "core",
    eventType,
    validTime: date.toISOString(),
    payload: {},
    metadata: {},
  }
}

const low = row(base + 280)
const high = row(base + 284)
const initial = { timeBucket: low.timeBucket, eventId: row(base).eventId }
const ids = (events: FlowcoreEvent[]) => events.map((e) => e.eventId)

async function tick(ms = 0) {
  // Bun advances a millisecond on advanceTimersByTime(0). A microtask flush must not age a cutoff row.
  if (ms > 0) jest.advanceTimersByTime(ms)
  for (let i = 0; i < 40; i++) await Promise.resolve()
}

// Rows in Cassandra order. Keep the exclusive cursor's position even when a lower row becomes visible later.
function fixture(rows: FlowcoreEvent[], options: Partial<FlowcoreDataPumpOptions> = {}, state = initial) {
  const dataSource = {
    tenant: "tenant",
    dataCore: "core",
    flowType: "flow",
    eventTypes: [...new Set(rows.map((e) => e.eventType))],
  }
  const source = new FlowcoreDataSource({ auth, dataSource, noTranslation: true })
  const buckets = [...new Set([state.timeBucket, ...rows.map((e) => e.timeBucket)])]
  source.getClosestTimeBucket = async (bucket) => bucket
  source.getTimeBuckets = async () => buckets
  source.getNextTimeBucket = async (bucket) => buckets[buckets.indexOf(bucket) + 1] ?? null
  const reads: { bucket: string; after?: string; cursor?: string; to?: string }[] = []
  const writes: FlowcoreDataPumpState[] = []
  const hidden = new Set<FlowcoreEvent>()
  source.getEvents = async (from, amount, to, cursor): Promise<EventListOutput> => {
    reads.push({ bucket: from.timeBucket, after: from.eventId, cursor, to })
    const start = rows.findIndex((e) => e.eventId === (cursor ?? from.eventId)) + 1
    const events = rows
      .slice(start)
      .filter(
        (e) =>
          e.timeBucket === from.timeBucket &&
          !hidden.has(e) &&
          (!to || TimeUuid.fromString(e.eventId).isBefore(TimeUuid.fromString(to))),
      )
      .slice(0, amount)
    return { events, nextCursor: events.length === amount ? events.at(-1)!.eventId : undefined }
  }
  const pump = FlowcoreDataPump.create(
    {
      auth,
      dataSource,
      notifier: { type: "poller", intervalMs: 1000 },
      stateManager: {
        getState: () => ({ ...state }),
        setState: (s) => {
          writes.push(s)
        },
      },
      readLagMs: 100,
      ...options,
    },
    source,
  )
  pumps.push(pump)
  return {
    pump,
    source,
    reads,
    writes,
    hidden,
    async start() {
      await pump.start(() => {})
      await tick()
    },
  }
}

describe("bounded live read lag", () => {
  for (const merged of [false, true]) {
    it(`rereads before delivery when a lower ${merged ? "merged" : "same-type"} ID appears late`, async () => {
      jest.useFakeTimers({ now: base + 312 })
      const higher = merged ? row(base + 284, "b") : high
      const f = fixture([low, higher])
      f.hidden.add(low)
      await f.start()
      expect(f.pump.getSnapshot()?.bufferDepth).toBe(0)
      expect(f.pump.getSnapshot()?.eventId).toBe(initial.eventId)
      expect(f.writes).toEqual([])
      await tick(10)
      f.hidden.clear()
      await tick(91)
      expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, higher.eventId])
      expect(f.reads[1].after).toBe(initial.eventId)
      await f.pump.acknowledge([higher.eventId])
      expect(f.writes).toEqual([])
      await f.pump.acknowledge([low.eventId])
      expect(f.writes).toEqual([{ timeBucket: higher.timeBucket, eventId: higher.eventId }])
      await tick(1000)
      expect(f.pump.getSnapshot()?.pulledTotal).toBe(2)
    })
  }

  it("keeps the settled prefix and drops the continuation past a deferred suffix on full pages", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const prefix = row(base + 100)
    const f = fixture([prefix, low, high], { bufferSize: 2 })
    f.hidden.add(low)
    await f.start()
    expect(ids(await f.pump.reserve(2))).toEqual([prefix.eventId])
    await f.pump.acknowledge([prefix.eventId])
    f.hidden.clear()
    await tick(101)
    expect(f.reads[1]).toMatchObject({ after: prefix.eventId, cursor: undefined })
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
    await f.pump.acknowledge([high.eventId])
    expect(f.writes.at(-1)?.eventId).toBe(prefix.eventId)
    await f.pump.fail([low.eventId])
    expect(f.writes.at(-1)?.eventId).toBe(high.eventId)
    await tick()
    expect(f.reads.at(-1)?.cursor).toBe(high.eventId)
    expect(f.pump.getSnapshot()?.pulledTotal).toBe(3)
  })

  it("resumes a one-row merged page from a durable ACK with equal milliseconds and ticks", async () => {
    jest.useFakeTimers({ now: base + 312 })
    // Requires the API to return Cassandra's complete order, including equal-tick tie breaks.
    const tie = row(base + 280, "b", 2)
    const later = row(base + 280, "a", 1, 1)
    const rows = [low, tie, later]
    const f = fixture(rows, { bufferSize: 1 })
    f.hidden.add(low)
    await f.start()
    expect(f.pump.getSnapshot()?.bufferDepth).toBe(0)
    f.hidden.clear()
    await tick(101)
    expect(ids(await f.pump.reserve(1))).toEqual([low.eventId])
    await f.pump.acknowledge([low.eventId])
    await tick()
    expect(ids(await f.pump.reserve(1))).toEqual([tie.eventId])
    f.pump.stop()
    const resumed = fixture(rows, { bufferSize: 1 }, { timeBucket: low.timeBucket, eventId: f.writes[0].eventId! })
    await resumed.start()
    expect(ids(await resumed.pump.reserve(1))).toEqual([tie.eventId])
    await resumed.pump.acknowledge([tie.eventId])
    await tick()
    expect(ids(await resumed.pump.reserve(1))).toEqual([later.eventId])
  })

  it("rechecks an empty previous hour before reading the indexed next hour", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 30 })
    const last = row(hour - 5),
      next = row(hour + 1)
    const f = fixture([last, next])
    f.hidden.add(last)
    await f.start()
    expect(f.reads.map((r) => r.bucket)).toEqual([last.timeBucket])
    f.hidden.clear()
    await tick(101)
    expect(f.reads[1].bucket).toBe(last.timeBucket)
    expect(ids(await f.pump.reserve(2))).toEqual([last.eventId, next.eventId])
  })

  it("does not let a missing index entry skip the resume hour during rollover", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 30 })
    const last = row(hour - 5),
      next = row(hour + 1)
    const f = fixture([last, next])
    f.source.getClosestTimeBucket = async () => next.timeBucket
    f.source.getNextTimeBucket = async () => null
    await f.start()
    expect(f.reads[0].bucket).toBe(last.timeBucket)
    await tick(101)
    expect(ids(await f.pump.reserve(2))).toEqual([last.eventId, next.eventId])
  })

  it("preserves a previous page's exclusive position on a fully deferred continuation", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const prefix = row(base + 100)
    const f = fixture([prefix, low, high], { bufferSize: 1 })
    f.hidden.add(low)
    await f.start()
    await f.pump.acknowledge(ids(await f.pump.reserve(1)))
    await tick()
    expect(f.reads[1].cursor).toBe(prefix.eventId)
    expect(f.pump.getSnapshot()?.eventId).toBe(prefix.eventId)
    f.hidden.clear()
    await tick(101)
    expect(f.reads[2]).toMatchObject({ after: prefix.eventId, cursor: undefined })
    expect(ids(await f.pump.reserve(1))).toEqual([low.eventId])
  })

  it("waits normally when the only later indexed hour is in the future", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([row(base + 3_600_000)], { readLagMs: 10 })
    await f.start()
    await tick(500)
    expect(f.reads).toHaveLength(1)
    expect(f.pump.getSnapshot()?.isLive).toBe(true)
  })

  it("reads through a recent stop hour even when it is missing in the bucket index", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 30 })
    const next = row(hour + 1)
    const f = fixture([next], { stopAt: new Date(hour + 10) })
    f.source.getClosestTimeBucket = async () => initial.timeBucket
    f.source.getNextTimeBucket = async () => null
    await f.start()
    await tick(101)
    expect(f.pump.getSnapshot()?.bufferDepth).toBe(1)
    expect(ids(await f.pump.reserve(1))).toEqual([next.eventId])
    await f.pump.acknowledge([next.eventId])
    await tick()
    expect(f.pump.isRunning).toBe(false)
  })

  it("does not complete stopAt on an empty read inside the lag", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([low, high], { stopAt: new Date(base + 282) })
    f.hidden.add(low)
    await f.start()
    expect(f.pump.isRunning).toBe(true)
    f.hidden.clear()
    await tick(101)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId])
    await f.pump.acknowledge([low.eventId])
    await tick()
    expect(f.pump.isRunning).toBe(false)
  })

  it("uses request start even when a slow response outlasts the lag", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([low, high])
    f.hidden.add(low)
    const get = f.source.getEvents
    f.source.getEvents = async (...args) => {
      const page = await get(...args)
      if (f.reads.length === 1) {
        f.hidden.clear()
        jest.advanceTimersByTime(200)
      }
      return page
    }
    await f.start()
    expect(f.reads[1].after).toBe(initial.eventId)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
  })

  it("cancels a pending reread on restart without advancing the saved position", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([low, high])
    f.hidden.add(low)
    await f.start()
    f.pump.restart({ ...initial })
    await tick()
    expect(f.reads).toHaveLength(2)
    expect(f.writes).toEqual([])
    f.hidden.clear()
    await tick(101)
    expect(f.pump.getSnapshot()?.pulledTotal).toBe(2)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
    expect(f.reads).toHaveLength(4) // two attempts, settled page, then empty
  })

  it("retries a rejected handler without saving the speculative or failed batch", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const attempts: string[][] = []
    const f = fixture([low, high], {
      achknowledgeTimeoutMs: 50,
      processor: {
        concurrency: 2,
        handler: async (batch) => {
          attempts.push(ids(batch))
          if (attempts.length === 1) throw Error("retry")
        },
      },
    })
    f.hidden.add(low)
    await f.start()
    expect(attempts).toEqual([])
    f.hidden.clear()
    await tick(101)
    expect(attempts).toEqual([[low.eventId, high.eventId]])
    expect(f.writes).toEqual([])
    await tick(50)
    expect(attempts).toEqual([
      [low.eventId, high.eventId],
      [low.eventId, high.eventId],
    ])
    expect(f.writes.map((w) => w.eventId)).toEqual([high.eventId])
  })

  it("keeps a live cooldown under sustained arrivals and defers the whole cutoff millisecond", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const rows = [row(base + 311), row(base + 311, "b", 2), row(base + 311, "a", 2, 100)]
    const f = fixture(rows, { readLagMs: 1 })
    await f.start()
    expect(f.pump.getSnapshot()?.bufferDepth).toBe(0)
    rows.push(row(base + 314))
    await tick(2)
    expect(f.pump.getSnapshot()?.bufferDepth).toBe(3)
    await tick(500)
    expect(f.reads).toHaveLength(2)
    await tick(500)
    expect(ids(await f.pump.reserve(4))).toEqual(ids(rows))
  })

  for (const mixed of [false, true]) {
    it(`Auto waits only remaining age${mixed ? " on a mixed old/recent page" : ""}`, async () => {
      jest.useFakeTimers({ now: base + 1250 })
      const prefix = row(base + 100)
      const f = fixture(mixed ? [prefix, low, high] : [low, high], { readLagMs: "auto" })
      f.hidden.add(low)
      await f.start()
      expect(f.pump.getSnapshot()?.bufferDepth).toBe(mixed ? 1 : 0)
      f.hidden.clear()
      await tick(33)
      expect(f.reads).toHaveLength(1)
      await tick(2)
      expect(ids(await f.pump.reserve(3))).toEqual(ids(mixed ? [prefix, low, high] : [low, high]))
      expect(f.reads[1]).toMatchObject({ after: mixed ? prefix.eventId : initial.eventId, cursor: undefined })
    })
  }

  for (const maxMs of [1, 10, 1000, 5000, 3_600_000]) {
    it(`Automatic maxMs ${maxMs} admits at exact age without cooldown`, async () => {
      jest.useFakeTimers({ now: base + 284 + maxMs - 1 })
      const f = fixture([high], { readLagMs: { mode: "auto", maxMs } })
      await f.start()
      expect(f.pump.getSnapshot()?.bufferDepth).toBe(0)
      expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(base + 284 + maxMs)
      await tick(1)
      expect(ids(await f.pump.reserve(1))).toEqual([high.eventId])
    })
    it(`Automatic maxMs ${maxMs} bounds future retry`, async () => {
      jest.useFakeTimers({ now: base + 1250 })
      const future = { ...row(base + 3_000_000_000), timeBucket: low.timeBucket }
      const f = fixture([future], { readLagMs: { mode: "auto", maxMs } })
      await f.start()
      expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(Date.now() + maxMs)
      await tick(maxMs)
      expect(f.reads.length).toBeGreaterThan(1)
    })
  }

  it("Automatic large cap waits only remaining age across rollover", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 4998 })
    const last = row(hour - 5),
      next = row(hour + 1)
    const f = fixture([last, next], { readLagMs: { mode: "auto", maxMs: 5000 } })
    f.hidden.add(last)
    await f.start()
    expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(hour + 5000)
    f.hidden.clear()
    await tick(2)
    expect(ids(await f.pump.reserve(2))).toEqual([last.eventId])
    await tick(1)
    expect(ids(await f.pump.reserve(2))).toEqual([next.eventId])
  })

  it("Automatic stopAt waits no more than its configured cap", async () => {
    jest.useFakeTimers({ now: base + 1250 })
    const f = fixture([], { readLagMs: { mode: "auto", maxMs: 10 }, stopAt: new Date(base + 2000) })
    await f.start()
    expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(Date.now() + 10)
  })

  it("counts an in-flight stopAt fetch toward the Automatic maximum", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([], { readLagMs: { mode: "auto", maxMs: 250 }, stopAt: new Date(base + 312) })
    const get = f.source.getEvents
    f.source.getEvents = async (...args) => {
      const page = await get(...args)
      if (f.reads.length === 1) jest.advanceTimersByTime(200)
      return page
    }
    await f.start()
    expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(base + 562)
    await tick(50)
    expect(f.reads).toHaveLength(2)
    expect(f.pump.isRunning).toBe(false)
  })

  it("rejects malformed Automatic objects", () => {
    for (const lag of [
      { mode: "auto" },
      { mode: "auto", maxMs: 0 },
      { mode: "auto", maxMs: 0.1 },
      { mode: "auto", maxMs: 3_600_001 },
      { mode: "auto", maxMs: 1000, extra: true },
      { mode: "other", maxMs: 1000 },
    ]) {
      expect(() => fixture([low], { readLagMs: lag as never })).toThrow(RangeError)
    }
  })

  it("Auto adds no lag for old IDs", async () => {
    jest.useFakeTimers({ now: base + 5000 })
    const f = fixture([low, high], { readLagMs: "auto" })
    await f.start()
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
    expect(f.reads).toHaveLength(2)
  })

  it("Auto drops full-page continuation past deferred rows and preserves the ACK gap", async () => {
    jest.useFakeTimers({ now: base + 1250 })
    const prefix = row(base + 100)
    const f = fixture([prefix, low, high], { readLagMs: "auto", bufferSize: 2 })
    f.hidden.add(low)
    await f.start()
    expect(ids(await f.pump.reserve(2))).toEqual([prefix.eventId])
    await f.pump.acknowledge([prefix.eventId])
    f.hidden.clear()
    await tick(35)
    expect(f.reads[1]).toMatchObject({ after: prefix.eventId, cursor: undefined })
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
    await f.pump.acknowledge([high.eventId])
    expect(f.writes.at(-1)?.eventId).toBe(prefix.eventId)
    await f.pump.acknowledge([low.eventId])
    expect(f.writes.at(-1)?.eventId).toBe(high.eventId)
  })

  it("Auto rereads a recent stopAt after remaining age before completing", async () => {
    jest.useFakeTimers({ now: base + 1250 })
    const f = fixture([low, high], { readLagMs: "auto", stopAt: new Date(base + 282) })
    f.hidden.add(low)
    await f.start()
    expect(f.pump.isRunning).toBe(true)
    f.hidden.clear()
    await tick(35)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId])
    await f.pump.acknowledge([low.eventId])
    await tick()
    expect(f.pump.isRunning).toBe(false)
  })

  it("Auto cancels a pending wait on restart", async () => {
    jest.useFakeTimers({ now: base + 1250 })
    const f = fixture([low, high], { readLagMs: "auto" })
    f.hidden.add(low)
    await f.start()
    f.pump.restart({ ...initial })
    await tick()
    expect(f.reads).toHaveLength(2)
    expect(f.writes).toEqual([])
    f.hidden.clear()
    await tick(35)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId, high.eventId])
  })

  it("Auto waits only remaining age at an hour boundary", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 980 })
    const last = row(hour - 5),
      next = row(hour + 1)
    const f = fixture([last, next], { readLagMs: "auto" })
    f.hidden.add(last)
    await f.start()
    f.hidden.clear()
    await tick(21)
    expect(f.reads[1].bucket).toBe(last.timeBucket)
    await tick(1)
    expect(ids(await f.pump.reserve(2))).toEqual([last.eventId, next.eventId])
  })

  it("Auto bounds retries for a future-dated outlier so older arrivals still progress", async () => {
    jest.useFakeTimers({ now: base + 1250 })
    // Corrupt/future UUID within the current bucket must not overflow setTimeout.
    const future = { ...row(base + 3_000_000_000), timeBucket: low.timeBucket }
    const f = fixture([low, future], { readLagMs: "auto" })
    f.hidden.add(low)
    await f.start()
    expect(f.reads).toHaveLength(1)
    f.hidden.clear()
    await tick(1000)
    expect(f.reads).toHaveLength(2)
    expect(ids(await f.pump.reserve(2))).toEqual([low.eventId])
    await tick(1000)
    expect(f.reads).toHaveLength(3)
  })

  it("Custom rechecks the previous hour after only its remaining lag", async () => {
    const hour = Date.parse("2026-12-15T09:00:00Z")
    jest.useFakeTimers({ now: hour + 3_599_900 })
    const last = row(hour - 5),
      next = row(hour + 1)
    const f = fixture([last, next], { readLagMs: 3_600_000 })
    f.hidden.add(last)
    await f.start()
    expect(f.pump.getSnapshot()?.readLagUntilMs).toBe(hour + 3_600_000)
    f.hidden.clear()
    await tick(100)
    await tick(2)
    expect(ids(await f.pump.reserve(2))).toEqual([last.eventId, next.eventId])
  })

  it("exposes a bounded watchdog deadline only during a deliberate wait", async () => {
    jest.useFakeTimers({ now: base + 312 })
    const f = fixture([high], { readLagMs: 1_200_000 })
    await f.start()
    const until = f.pump.getSnapshot()?.readLagUntilMs
    expect(until).toBeGreaterThan(Date.now() + 600_000)
    expect(until).toBe(base + 284 + 1_200_001)
    expect(f.writes).toEqual([])
    await tick(until! - Date.now())
    expect(ids(await f.pump.reserve(1))).toEqual([high.eventId])
    expect(f.pump.getSnapshot()?.readLagUntilMs).toBeUndefined()
  })

  it("rejects invalid delays", () => {
    for (const readLagMs of [-1, 0.5, NaN, Infinity, 3_600_001, null as unknown as number]) {
      expect(() => fixture([low], { readLagMs })).toThrow(RangeError)
    }
  })

  for (const lag of [0, 100]) {
    it(`documents the forward-only limit with lag ${lag}ms`, async () => {
      jest.useFakeTimers({ now: base + 312 + lag })
      const f = fixture([low, high], { readLagMs: lag })
      f.hidden.add(low)
      await f.start()
      expect(ids(await f.pump.reserve(2))).toEqual([high.eventId])
      await f.pump.acknowledge([high.eventId])
      f.hidden.clear()
      await tick(1000)
      expect(f.reads.at(-1)?.after).toBe(high.eventId)
      expect(f.pump.getSnapshot()?.pulledTotal).toBe(1)
    })
  }
})
