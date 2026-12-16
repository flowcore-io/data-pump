import { afterEach, describe, expect, it } from "bun:test"
import type { EventListOutput, FlowcoreEvent } from "@flowcore/sdk"
import { TimeUuid } from "@flowcore/time-uuid"
import { FlowcoreDataPump } from "../../src/data-pump/data-pump.ts"
import { FlowcoreDataSource } from "../../src/data-pump/data-source.ts"
import type { FlowcoreDataPumpState, FlowcoreDataPumpStateManager } from "../../src/data-pump/types.ts"

const AUTH = { apiKey: "fc_testid_testsecret" }
const DATA_SOURCE = {
  tenant: "test-tenant",
  dataCore: "test-data-core",
  flowType: "test-flow.0",
  eventTypes: ["alpha.0", "beta.0"],
}

const pumps: FlowcoreDataPump[] = []

afterEach(() => {
  for (const pump of pumps.splice(0)) pump.stop()
})

function event(index: number, hour = 12, eventType = index % 2 === 0 ? "alpha.0" : "beta.0"): FlowcoreEvent {
  const date = new Date(Date.UTC(2026, 8, 23, hour, 0, index))
  return {
    eventId: TimeUuid.fromDate(date).toString(),
    timeBucket: `20260923${hour.toString().padStart(2, "0")}0000`,
    tenant: "test-tenant",
    dataCoreId: "test-data-core",
    flowType: "test-flow.0",
    eventType,
    metadata: {},
    validTime: date.toISOString(),
    payload: { index },
  }
}

class OnePageSource extends FlowcoreDataSource {
  private fetched = false

  constructor(private readonly events: FlowcoreEvent[]) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.events[0]?.timeBucket ?? "20260923120000")
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override getEvents(): Promise<EventListOutput> {
    if (this.fetched) return new Promise(() => {})
    this.fetched = true
    return Promise.resolve({ events: this.events, nextCursor: undefined })
  }
}

class CursorPagesSource extends FlowcoreDataSource {
  public calls = 0

  constructor(
    private readonly firstPage: FlowcoreEvent[],
    private readonly secondPage: FlowcoreEvent[],
  ) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.firstPage[0]!.timeBucket)
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override getEvents(
    _from: FlowcoreDataPumpState,
    _amount: number,
    _toEventId?: string,
    cursor?: string,
  ): Promise<EventListOutput> {
    this.calls++
    if (!cursor) return Promise.resolve({ events: this.firstPage, nextCursor: "next" })
    if (cursor === "next") return Promise.resolve({ events: this.secondPage, nextCursor: undefined })
    return new Promise(() => {})
  }
}

class BucketPagesSource extends FlowcoreDataSource {
  private readonly fetchedBuckets = new Set<string>()

  constructor(private readonly pages: Map<string, FlowcoreEvent[]>) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.pages.keys().next().value ?? "20260923120000")
  }

  override getNextTimeBucket(timeBucket: string): Promise<string | null> {
    const buckets = [...this.pages.keys()]
    const index = buckets.indexOf(timeBucket)
    return Promise.resolve(index >= 0 ? (buckets[index + 1] ?? null) : null)
  }

  override getEvents(from: FlowcoreDataPumpState): Promise<EventListOutput> {
    if (this.fetchedBuckets.has(from.timeBucket)) return Promise.resolve({ events: [], nextCursor: undefined })
    this.fetchedBuckets.add(from.timeBucket)
    return Promise.resolve({ events: this.pages.get(from.timeBucket) ?? [], nextCursor: undefined })
  }
}

class ExclusiveResumeSource extends FlowcoreDataSource {
  public requestedStates: FlowcoreDataPumpState[] = []
  private fetched = false

  constructor(private readonly orderedEvents: FlowcoreEvent[]) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.orderedEvents[0]!.timeBucket)
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override getEvents(from: FlowcoreDataPumpState): Promise<EventListOutput> {
    this.requestedStates.push({ ...from })
    if (this.fetched) return new Promise(() => {})
    this.fetched = true
    const bucketEvents = this.orderedEvents.filter((item) => item.timeBucket >= from.timeBucket)
    const index = from.eventId ? bucketEvents.findIndex((item) => item.eventId === from.eventId) : -1
    return Promise.resolve({ events: bucketEvents.slice(index + 1), nextCursor: undefined })
  }
}

class GeneratedPagesSource extends FlowcoreDataSource {
  public calls = 0
  private nextIndex = 0

  constructor(private readonly delayMs = 0) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? "20260923120000")
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override async getEvents(_from: FlowcoreDataPumpState, amount: number): Promise<EventListOutput> {
    this.calls++
    if (this.delayMs) await new Promise((resolve) => setTimeout(resolve, this.delayMs))
    const events = Array.from({ length: amount }, () => event(this.nextIndex++))
    return { events, nextCursor: "more" }
  }
}

class FiniteStopSource extends FlowcoreDataSource {
  public calls = 0

  constructor(private readonly events: FlowcoreEvent[]) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.events[0]!.timeBucket)
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override getEvents(): Promise<EventListOutput> {
    this.calls++
    return Promise.resolve({ events: this.calls === 1 ? this.events : [], nextCursor: undefined })
  }
}

class RestartReplaySource extends FlowcoreDataSource {
  public calls = 0

  constructor(private readonly replayedEvent: FlowcoreEvent) {
    super({ auth: AUTH, dataSource: DATA_SOURCE, noTranslation: true })
  }

  override getTimeBuckets(): Promise<string[]> {
    return Promise.resolve([this.replayedEvent.timeBucket])
  }

  override getClosestTimeBucket(timeBucket?: string): Promise<string> {
    return Promise.resolve(timeBucket ?? this.replayedEvent.timeBucket)
  }

  override getNextTimeBucket(): Promise<null> {
    return Promise.resolve(null)
  }

  override getEvents(): Promise<EventListOutput> {
    this.calls++
    return Promise.resolve({ events: [this.replayedEvent], nextCursor: undefined })
  }
}

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void
  const promise = new Promise<void>((resolver) => {
    resolve = resolver
  })
  return { promise, resolve }
}

describe("bounded completion checkpoint drain", () => {
  for (const mode of ["handler-reject", "handler-timeout", "checkpoint-reject"] as const) {
    it(`settles awaited bounded completion after ${mode}`, async () => {
      const events = [event(0)]
      const emptyFetch = deferred()
      const failure = new Error(`synthetic ${mode}`)
      class EmptyStopSource extends FiniteStopSource {
        override async getEvents(): Promise<EventListOutput> {
          const page = await super.getEvents()
          if (!page.events.length) emptyFetch.resolve()
          return page
        }
      }
      let completed = false
      let completionError: unknown
      const pump = FlowcoreDataPump.create(
        {
          auth: AUTH,
          dataSource: DATA_SOURCE,
          stateManager: {
            getState: () => ({ timeBucket: events[0]!.timeBucket }),
            setState: async () => {
              throw failure
            },
          },
          bufferSize: 10,
          stopAt: new Date(events[0]!.validTime),
          terminalHandoff: {
            timeoutMs: 20,
            handler: async () => {
              if (mode === "handler-reject") throw failure
              if (mode === "handler-timeout") await new Promise(() => {})
            },
          },
          notifier: { type: "poller", intervalMs: 60_000 },
          noTranslation: true,
        },
        new EmptyStopSource(events),
      )
      pumps.push(pump)
      const started = pump.start().then(
        () => {
          completed = true
        },
        (error) => {
          completed = true
          completionError = error
        },
      )
      try {
        await emptyFetch.promise
        await new Promise((resolve) => setTimeout(resolve, 5))
        const reserved = await pump.reserve(1)
        const error = await pump.fail(reserved.map((item) => item.eventId)).then(
          () => undefined,
          (error) => error,
        )
        await waitUntil(() => completed, "terminal failure left bounded start pending")
        await started
        expect(error).toBeInstanceOf(Error)
        expect(completionError).toBe(error)
        if (mode !== "handler-timeout") expect(error).toBe(failure)
        expect(pump.isRunning).toBe(false)
      } finally {
        await pump.stopAndWait().catch(() => {})
      }
    })
  }

  it("does not let an old bounded drain cancel a new startup", async () => {
    const events = [event(0)]
    const writeStarted = deferred()
    const releaseWrite = deferred()
    const emptyFetch = deferred()
    let reads = 0
    class RestartStopSource extends FiniteStopSource {
      override async getEvents(): Promise<EventListOutput> {
        if (this.calls >= 2) return new Promise(() => {})
        if (this.calls === 1) {
          await writeStarted.promise
          emptyFetch.resolve()
        }
        return super.getEvents()
      }
    }
    const pump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager: {
          getState: () => {
            reads++
            return { timeBucket: events[0]!.timeBucket }
          },
          setState: async () => {
            writeStarted.resolve()
            await releaseWrite.promise
          },
        },
        bufferSize: 10,
        stopAt: new Date(events[0]!.validTime),
        terminalHandoff: { timeoutMs: 1000, handler: async () => {} },
        notifier: { type: "poller", intervalMs: 60_000 },
        noTranslation: true,
      },
      new RestartStopSource(events),
    )
    pumps.push(pump)
    try {
      await pump.start(() => {})
      const reserved = await pump.reserve(1)
      const ack = pump.acknowledge(reserved.map((item) => item.eventId))
      await emptyFetch.promise
      await new Promise((resolve) => setTimeout(resolve, 5))
      pump.stop()
      const restarted = pump.start(() => {})
      releaseWrite.resolve()
      await ack
      await restarted
      expect(reads).toBe(2)
      expect(pump.isRunning).toBe(true)
    } finally {
      releaseWrite.resolve()
      await pump.stopAndWait()
    }
  })

  for (const completionMode of ["callback", "promise"] as const) {
    for (const rejectWrite of [false, true]) {
      it(`${completionMode} completion waits for the final store and ${rejectWrite ? "propagates rejection" : "persists the tail"}`, async () => {
        const events = Array.from({ length: 10 }, (_, index) => event(index))
        const finalWriteStarted = deferred()
        const finalWriteRelease = deferred()
        const emptyFetchReturned = deferred()
        const failure = new Error("synthetic final checkpoint rejected")
        let persisted: FlowcoreDataPumpState = { timeBucket: events[0]!.timeBucket }
        let completed = false
        let completionError: unknown
        let checkpointAtCompletion: FlowcoreDataPumpState | undefined
        class GatedStopSource extends FiniteStopSource {
          override async getEvents(): Promise<EventListOutput> {
            if (this.calls > 0) {
              await finalWriteStarted.promise
              emptyFetchReturned.resolve()
            }
            return super.getEvents()
          }
        }
        const pump = FlowcoreDataPump.create(
          {
            auth: AUTH,
            dataSource: DATA_SOURCE,
            stateManager: {
              getState: () => persisted,
              setState: async (state) => {
                if (state.eventId === events[9]!.eventId) {
                  finalWriteStarted.resolve()
                  await finalWriteRelease.promise
                  if (rejectWrite) throw failure
                }
                persisted = { ...state }
              },
            },
            bufferSize: 10,
            stopAt: new Date(events[9]!.validTime),
            maxRedeliveryCount: 0,
            achknowledgeTimeoutMs: 60_000,
            terminalHandoff: { timeoutMs: 1000, handler: async () => {} },
            notifier: { type: "poller", intervalMs: 60_000 },
            noTranslation: true,
          },
          new GatedStopSource(events),
        )
        pumps.push(pump)
        const complete = (error?: unknown) => {
          completed = true
          completionError = error
          checkpointAtCompletion = { ...persisted }
        }
        const started =
          completionMode === "callback" ? pump.start(complete) : pump.start().then(() => complete(), complete)
        try {
          await waitUntil(() => pump.getSnapshot()?.bufferDepth === 10, "bounded pump did not fill")
          for (let index = 0; index < 9; index++) {
            const batch = await pump.reserve(1)
            await pump.acknowledge(batch.map((item) => item.eventId))
          }
          const final = await pump.reserve(1)
          const acknowledged = pump.acknowledge(final.map((item) => item.eventId)).then(
            () => undefined,
            (error) => error,
          )
          await emptyFetchReturned.promise
          await new Promise((resolve) => setTimeout(resolve, 5))
          expect(completed).toBe(false)
          expect(persisted.eventId).toBe(events[8]!.eventId)
          finalWriteRelease.resolve()
          const ackError = await acknowledged
          await waitUntil(() => completed, "bounded completion did not settle")
          await started
          expect(completionError).toBe(rejectWrite ? failure : undefined)
          expect(ackError).toBe(rejectWrite ? failure : undefined)
          expect(checkpointAtCompletion?.eventId).toBe(events[rejectWrite ? 8 : 9]!.eventId)
          expect(pump.isRunning).toBe(false)
        } finally {
          finalWriteRelease.resolve()
          await pump.stopAndWait().catch(() => {})
        }
      })
    }
  }
})

async function waitUntil(condition: () => boolean, message: string): Promise<void> {
  for (let attempt = 0; attempt < 1_000; attempt++) {
    if (condition()) return
    await new Promise((resolve) => setTimeout(resolve, 1))
  }
  throw new Error(message)
}

async function startPump(
  events: FlowcoreEvent[],
  stateManager: FlowcoreDataPumpStateManager,
  source: FlowcoreDataSource = new OnePageSource(events),
  minimumBufferDepth = events.length,
): Promise<FlowcoreDataPump> {
  const pump = FlowcoreDataPump.create(
    {
      auth: AUTH,
      dataSource: DATA_SOURCE,
      stateManager,
      notifier: { type: "poller", intervalMs: 60_000 },
      bufferSize: Math.max(events.length, 1),
      achknowledgeTimeoutMs: 60_000,
      noTranslation: true,
    },
    source,
  )
  pumps.push(pump)
  void pump.start(() => {})
  await waitUntil(() => (pump.getSnapshot()?.bufferDepth ?? 0) >= minimumBufferDepth, "pump did not fill its buffer")
  return pump
}

async function startRestartablePump(
  replayedEvent: FlowcoreEvent,
  stateManager: FlowcoreDataPumpStateManager,
  failedHandler: (events: FlowcoreEvent[]) => Promise<void>,
  achknowledgeTimeoutMs = 60_000,
): Promise<{ pump: FlowcoreDataPump; source: RestartReplaySource }> {
  const source = new RestartReplaySource(replayedEvent)
  const pump = FlowcoreDataPump.create(
    {
      auth: AUTH,
      dataSource: DATA_SOURCE,
      stateManager,
      processor: { handler: () => Promise.resolve(), failedHandler },
      paused: true,
      notifier: { type: "poller", intervalMs: 60_000 },
      bufferSize: 1,
      maxRedeliveryCount: 0,
      achknowledgeTimeoutMs,
      noTranslation: true,
    },
    source,
  )
  pumps.push(pump)
  void pump.start(() => {})
  await waitUntil(() => source.calls >= 1 && pump.getSnapshot()?.bufferDepth === 1, "pump did not fetch the event")
  return { pump, source }
}

describe("contiguous checkpoint frontier", () => {
  it("does not checkpoint an unfinished event when a later event is acknowledged first", async () => {
    const events = [event(0), event(1), event(2)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })

    const reserved = await pump.reserve(2)
    await pump.acknowledge([reserved[1]!.eventId])

    expect(checkpoints).toEqual([])
  })

  it("keeps the fetch window bounded while a completion gap is open", async () => {
    const events = [event(0), event(1), event(2)]
    const source = new CursorPagesSource(events.slice(0, 2), events.slice(2))
    const pump = await startPump(
      events.slice(0, 2),
      {
        getState: () => ({ timeBucket: events[0]!.timeBucket }),
        setState: () => {},
      },
      source,
    )
    const reserved = await pump.reserve(2)

    await pump.acknowledge([reserved[1]!.eventId])
    await new Promise((resolve) => setTimeout(resolve, 5))
    expect(source.calls).toBe(1)

    await pump.acknowledge([reserved[0]!.eventId])
    await waitUntil(() => source.calls >= 2, "fetching did not resume after the gap closed")
    await waitUntil(() => pump.getSnapshot()?.bufferDepth === 1, "second page was not buffered")
    const [next] = await pump.reserve(1)
    expect(next?.eventId).toBe(events[2]!.eventId)
  })

  it("releases a larger fetch window only after the open gap closes", async () => {
    const events = Array.from({ length: 11 }, (_, index) => event(index))
    const source = new CursorPagesSource(events.slice(0, 10), events.slice(10))
    const pump = await startPump(
      events.slice(0, 10),
      {
        getState: () => ({ timeBucket: events[0]!.timeBucket }),
        setState: () => {},
      },
      source,
    )
    const reserved = await pump.reserve(10)

    await pump.acknowledge(reserved.slice(1).map((item) => item.eventId))
    await new Promise((resolve) => setTimeout(resolve, 5))
    expect(source.calls).toBe(1)
    expect(pump.getSnapshot()?.checkpointQueueDepth).toBe(10)

    await pump.acknowledge([reserved[0]!.eventId])
    await waitUntil(() => source.calls >= 2, "fetching did not resume after the larger gap closed")
  })

  it("does not finish stopAt while a checkpoint gap remains open", async () => {
    const events = [event(0), event(1), event(2)]
    const source = new FiniteStopSource(events)
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager: {
          getState: () => ({ timeBucket: events[0]!.timeBucket }),
          setState: (state) => {
            checkpoints.push({ ...state })
          },
        },
        notifier: { type: "poller", intervalMs: 60_000 },
        bufferSize: events.length,
        stopAt: new Date(events[2]!.validTime),
        achknowledgeTimeoutMs: 60_000,
        noTranslation: true,
      },
      source,
    )
    pumps.push(pump)
    void pump.start(() => {})
    await waitUntil(() => pump.getSnapshot()?.bufferDepth === events.length, "stopAt pump did not fill")
    const reserved = await pump.reserve(events.length)

    await pump.acknowledge(reserved.slice(1).map((item) => item.eventId))
    await new Promise((resolve) => setTimeout(resolve, 5))
    expect(pump.isRunning).toBe(true)
    expect(checkpoints).toEqual([])

    await pump.acknowledge([reserved[0]!.eventId])
    await waitUntil(() => !pump.isRunning, "stopAt did not finish after the gap closed")
    expect(checkpoints.at(-1)).toEqual({ timeBucket: events[2]!.timeBucket, eventId: events[2]!.eventId })
  })

  it("advances through already completed later events once the gap closes", async () => {
    const events = [event(0), event(1), event(2)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })

    const reserved = await pump.reserve(2)
    await pump.acknowledge([reserved[1]!.eventId])
    await pump.acknowledge([reserved[0]!.eventId])

    expect(checkpoints).toEqual([{ timeBucket: events[1]!.timeBucket, eventId: events[1]!.eventId }])
  })

  it("checkpoints partial, complete, unknown, and empty acknowledgements at the safe boundary", async () => {
    const events = [event(0), event(1), event(2)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })

    await pump.acknowledge([])
    await pump.acknowledge(["00000000-0000-1000-8000-000000000000"])
    expect(checkpoints).toEqual([])

    const reserved = await pump.reserve(3)
    await pump.acknowledge([reserved[0]!.eventId])
    await pump.acknowledge([reserved[1]!.eventId, reserved[2]!.eventId])

    expect(checkpoints).toEqual([
      { timeBucket: events[0]!.timeBucket, eventId: events[0]!.eventId },
      { timeBucket: events[2]!.timeBucket, eventId: events[2]!.eventId },
    ])
  })

  it("uses source order across event types instead of event-type or lexical ordering", async () => {
    const events = [event(0, 12, "beta.0"), event(1, 12, "alpha.0"), event(2, 12, "beta.0")]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })

    const reserved = await pump.reserve(3)
    await pump.acknowledge([reserved[2]!.eventId, reserved[1]!.eventId])
    expect(checkpoints).toEqual([])
    await pump.acknowledge([reserved[0]!.eventId])

    expect(checkpoints).toEqual([{ timeBucket: events[2]!.timeBucket, eventId: events[2]!.eventId }])
  })

  it("persists the completed event's bucket when the frontier crosses buckets", async () => {
    const events = [event(59, 12), event(0, 13), event(1, 13)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const source = new BucketPagesSource(
      new Map([
        [events[0]!.timeBucket, [events[0]!]],
        [events[1]!.timeBucket, events.slice(1)],
      ]),
    )
    const pump = await startPump(
      events,
      {
        getState: () => ({ timeBucket: events[0].timeBucket }),
        setState: (state) => {
          checkpoints.push({ ...state })
        },
      },
      source,
    )

    const reserved = await pump.reserve(3)
    await pump.acknowledge([reserved[1]!.eventId])
    await pump.acknowledge([reserved[0]!.eventId])

    expect(checkpoints).toEqual([{ timeBucket: events[1]!.timeBucket, eventId: events[1]!.eventId }])
  })

  it("resumes after an in-order partial acknowledgement without skipping the next event", async () => {
    const previous = event(59, 11)
    const events = [event(0), event(1), event(2)]
    let persisted: FlowcoreDataPumpState = { timeBucket: previous.timeBucket, eventId: previous.eventId }
    const stateManager: FlowcoreDataPumpStateManager = {
      getState: () => ({ ...persisted }),
      setState: (state) => {
        persisted = { ...state }
      },
    }
    const firstPump = await startPump(events, stateManager, new ExclusiveResumeSource([previous, ...events]))
    const reserved = await firstPump.reserve(2)

    await firstPump.acknowledge([reserved[0]!.eventId])
    firstPump.stop()

    const resumedPump = await startPump(
      events.slice(1),
      stateManager,
      new ExclusiveResumeSource([previous, ...events]),
      events.length - 1,
    )
    const replayed = await resumedPump.reserve(events.length - 1)

    expect(persisted).toEqual({ timeBucket: events[0]!.timeBucket, eventId: events[0]!.eventId })
    expect(replayed.map((item) => item.eventId)).toEqual(events.slice(1).map((item) => item.eventId))
  })

  it("resumes after the last contiguous completion without skipping unfinished work", async () => {
    const previous = event(59, 11)
    const events = [event(0), event(1), event(2)]
    let persisted: FlowcoreDataPumpState = { timeBucket: previous.timeBucket, eventId: previous.eventId }
    const stateManager: FlowcoreDataPumpStateManager = {
      getState: () => ({ ...persisted }),
      setState: (state) => {
        persisted = { ...state }
      },
    }
    const firstSource = new ExclusiveResumeSource([previous, ...events])
    const firstPump = await startPump(events, stateManager, firstSource)
    const reserved = await firstPump.reserve(2)

    await firstPump.acknowledge([reserved[1]!.eventId])
    firstPump.stop()

    const resumeSource = new ExclusiveResumeSource([previous, ...events])
    const resumedPump = await startPump(events, stateManager, resumeSource, 1)
    const replayed = await resumedPump.reserve(3)

    expect(persisted).toEqual({ timeBucket: previous.timeBucket, eventId: previous.eventId })
    expect(resumeSource.requestedStates[0]).toEqual(persisted)
    expect(replayed.map((item) => item.eventId)).toEqual(events.map((item) => item.eventId))
  })

  it("restarts a paused pump after an out-of-order acknowledgement without skipping the gap", async () => {
    const previous = event(59, 11)
    const events = [event(0), event(1), event(2)]
    let persisted: FlowcoreDataPumpState = { timeBucket: previous.timeBucket, eventId: previous.eventId }
    const stateManager: FlowcoreDataPumpStateManager = {
      getState: () => ({ ...persisted }),
      setState: (state) => {
        persisted = { ...state }
      },
    }
    const firstPump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager,
        processor: { handler: () => Promise.resolve() },
        paused: true,
        notifier: { type: "poller", intervalMs: 60_000 },
        bufferSize: events.length,
        achknowledgeTimeoutMs: 60_000,
        noTranslation: true,
      },
      new ExclusiveResumeSource([previous, ...events]),
    )
    pumps.push(firstPump)
    void firstPump.start(() => {})
    await waitUntil(() => firstPump.getSnapshot()?.bufferDepth === events.length, "paused pump did not fill")
    const reserved = await firstPump.reserve(2)
    expect(firstPump.isPaused).toBe(true)
    await firstPump.acknowledge([reserved[1]!.eventId])
    firstPump.stop()

    const resumedPump = await startPump(
      events,
      stateManager,
      new ExclusiveResumeSource([previous, ...events]),
      events.length,
    )
    const replayed = await resumedPump.reserve(events.length)

    expect(persisted).toEqual({ timeBucket: previous.timeBucket, eventId: previous.eventId })
    expect(replayed.map((item) => item.eventId)).toEqual(events.map((item) => item.eventId))
  })

  it("treats duplicate event IDs in one page as one acknowledgement identity", async () => {
    const duplicate = event(0)
    const events = [duplicate, { ...duplicate, payload: { index: 1 } }, event(2)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: duplicate.timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })
    const reserved = await pump.reserve(3)

    await pump.acknowledge([duplicate.eventId])

    expect(checkpoints).toEqual([{ timeBucket: duplicate.timeBucket, eventId: duplicate.eventId }])
    expect(pump.getSnapshot()?.bufferDepth).toBe(1)
    expect(reserved[2]!.eventId).toBe(events[2]!.eventId)
  })

  it("serializes checkpoint writes so a slower earlier write cannot overwrite a later frontier", async () => {
    const events = [event(0), event(1)]
    const writes: FlowcoreDataPumpState[] = []
    let releaseFirst!: () => void
    const firstWrite = new Promise<void>((resolve) => {
      releaseFirst = resolve
    })
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        writes.push({ ...state })
        return writes.length === 1 ? firstWrite : Promise.resolve()
      },
    })
    const reserved = await pump.reserve(2)

    const firstAcknowledgement = pump.acknowledge([reserved[0]!.eventId])
    await waitUntil(() => writes.length === 1, "first checkpoint write did not start")
    const secondAcknowledgement = pump.acknowledge([reserved[1]!.eventId])
    await new Promise((resolve) => setTimeout(resolve, 5))
    expect(writes).toEqual([{ timeBucket: events[0]!.timeBucket, eventId: events[0]!.eventId }])

    releaseFirst()
    await Promise.all([firstAcknowledgement, secondAcknowledgement])
    expect(writes).toEqual([
      { timeBucket: events[0]!.timeBucket, eventId: events[0]!.eventId },
      { timeBucket: events[1]!.timeBucket, eventId: events[1]!.eventId },
    ])
  })

  it("continues with a later contiguous checkpoint after an earlier persistence error", async () => {
    const events = [event(0), event(1)]
    const writes: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        writes.push({ ...state })
        if (writes.length === 1) return Promise.reject(new Error("checkpoint unavailable"))
      },
    })
    const reserved = await pump.reserve(2)

    await expect(pump.acknowledge([reserved[0]!.eventId])).rejects.toThrow("checkpoint unavailable")
    await pump.acknowledge([reserved[1]!.eventId])

    expect(writes).toEqual([
      { timeBucket: events[0]!.timeBucket, eventId: events[0]!.eventId },
      { timeBucket: events[1]!.timeBucket, eventId: events[1]!.eventId },
    ])
  })

  it("treats terminal failures as completed without advancing past an earlier unfinished event", async () => {
    const events = [event(0), event(1)]
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = await startPump(events, {
      getState: () => ({ timeBucket: events[0].timeBucket }),
      setState: (state) => {
        checkpoints.push({ ...state })
      },
    })
    const reserved = await pump.reserve(2)

    await pump.fail([reserved[1]!.eventId])
    expect(checkpoints).toEqual([])
    await pump.acknowledge([reserved[0]!.eventId])

    expect(checkpoints).toEqual([{ timeBucket: events[1]!.timeBucket, eventId: events[1]!.eventId }])
  })

  it("keeps fetching after direct fail completes terminally even when failedHandler throws", async () => {
    const source = new GeneratedPagesSource(1)
    const checkpoints: FlowcoreDataPumpState[] = []
    const pump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager: {
          getState: () => ({ timeBucket: "20260923120000" }),
          setState: (state) => {
            checkpoints.push({ ...state })
          },
        },
        processor: {
          handler: () => Promise.resolve(),
          failedHandler: () => {
            throw new Error("failedHandler unavailable")
          },
        },
        paused: true,
        notifier: { type: "poller", intervalMs: 60_000 },
        bufferSize: 10,
        achknowledgeTimeoutMs: 60_000,
        noTranslation: true,
      },
      source,
    )
    pumps.push(pump)
    void pump.start(() => {})
    await waitUntil(() => pump.getSnapshot()?.bufferDepth === 10, "pump did not fill the direct-fail buffer")
    const [failed] = await pump.reserve(1)

    await expect(pump.fail([failed!.eventId])).rejects.toThrow("failedHandler unavailable")
    await waitUntil(() => source.calls >= 2, "direct terminal failure permanently stalled fetching")

    expect(checkpoints[0]).toEqual({ timeBucket: failed!.timeBucket, eventId: failed!.eventId })
  })

  it("keeps processor mode fetching after terminal callbacks throw", async () => {
    const source = new GeneratedPagesSource(1)
    let failedHandlerCalls = 0
    let finallyFailedCalls = 0
    const pump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager: { getState: () => ({ timeBucket: "20260923120000" }), setState: () => {} },
        processor: {
          concurrency: 1,
          handler: async (events) => {
            if ((events[0]!.payload as { index: number }).index === 0) throw new Error("poison")
          },
          failedHandler: () => {
            failedHandlerCalls++
            throw new Error("failedHandler unavailable")
          },
        },
        notifier: { type: "poller", intervalMs: 60_000 },
        bufferSize: 10,
        maxRedeliveryCount: 0,
        achknowledgeTimeoutMs: 5,
        noTranslation: true,
      },
      source,
    )
    pump.onFinalyFailed(() => {
      finallyFailedCalls++
      throw new Error("final callback unavailable")
    })
    pumps.push(pump)
    void pump.start(() => {})

    await waitUntil(() => failedHandlerCalls > 0 && finallyFailedCalls > 0, "terminal callbacks did not run")
    await waitUntil(() => source.calls >= 3, "processor terminal failure permanently stalled fetching")
  })

  it("does not let a stale direct failure callback complete a replayed event twice after restart", async () => {
    const previous = event(59, 11)
    const replayedEvent = event(0)
    const checkpoints: FlowcoreDataPumpState[] = []
    const failedHandler = deferred()
    let failedHandlerCalls = 0
    const { pump, source } = await startRestartablePump(
      replayedEvent,
      {
        getState: () => ({ timeBucket: previous.timeBucket, eventId: previous.eventId }),
        setState: (state) => {
          checkpoints.push({ ...state })
        },
      },
      () => {
        failedHandlerCalls++
        return failedHandler.promise
      },
    )
    const [oldDelivery] = await pump.reserve(1)

    const oldFailure = pump.fail([oldDelivery!.eventId])
    await waitUntil(() => failedHandlerCalls === 1, "old failed handler did not start")
    expect(checkpoints).toEqual([{ timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId }])
    pump.restart({ timeBucket: previous.timeBucket, eventId: previous.eventId })
    await waitUntil(
      () => source.calls >= 2 && pump.getSnapshot()?.bufferDepth === 1,
      "event was not replayed after restart",
    )
    const [newDelivery] = await pump.reserve(1)

    await pump.acknowledge([newDelivery!.eventId])
    failedHandler.resolve()
    await oldFailure
    expect(checkpoints).toEqual([
      { timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId },
      { timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId },
    ])
  })

  it("does not let a stale terminal reopen callback complete a replayed event twice after restart", async () => {
    const previous = event(59, 11)
    const replayedEvent = event(0)
    const checkpoints: FlowcoreDataPumpState[] = []
    const failedHandler = deferred()
    let failedHandlerCalls = 0
    const { pump, source } = await startRestartablePump(
      replayedEvent,
      {
        getState: () => ({ timeBucket: previous.timeBucket, eventId: previous.eventId }),
        setState: (state) => {
          checkpoints.push({ ...state })
        },
      },
      () => {
        failedHandlerCalls++
        return failedHandler.promise
      },
      20,
    )
    await pump.reserve(1)
    await waitUntil(() => failedHandlerCalls === 1, "terminal acknowledgement timeout did not start")
    expect(checkpoints).toEqual([{ timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId }])
    pump.restart({ timeBucket: previous.timeBucket, eventId: previous.eventId })
    await waitUntil(
      () => source.calls >= 2 && pump.getSnapshot()?.bufferDepth === 1,
      "event was not replayed after restart",
    )
    const [newDelivery] = await pump.reserve(1)

    await pump.acknowledge([newDelivery!.eventId])
    failedHandler.resolve()
    await new Promise((resolve) => setTimeout(resolve, 5))
    expect(checkpoints).toEqual([
      { timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId },
      { timeBucket: replayedEvent.timeBucket, eventId: replayedEvent.eventId },
    ])
  })
})

describe("opt-in durable terminal handoff", () => {
  async function fixture(
    handler: (events: FlowcoreEvent[], context: { signal: AbortSignal; reason: string }) => Promise<void>,
    timeoutMs = 200,
    beforeWrite?: (state: FlowcoreDataPumpState) => Promise<void>,
  ) {
    const events = [event(0), event(1), event(2)]
    let persisted: FlowcoreDataPumpState = { timeBucket: events[0]!.timeBucket }
    const writes: FlowcoreDataPumpState[] = []
    const source = new ExclusiveResumeSource(events)
    const pump = FlowcoreDataPump.create(
      {
        auth: AUTH,
        dataSource: DATA_SOURCE,
        stateManager: {
          getState: () => persisted,
          setState: async (state) => {
            await beforeWrite?.(state)
            persisted = { ...state }
            writes.push(persisted)
          },
        },
        bufferSize: 3,
        maxRedeliveryCount: 0,
        achknowledgeTimeoutMs: 40,
        notifier: { type: "poller", intervalMs: 60_000 },
        noTranslation: true,
        terminalHandoff: { handler, timeoutMs },
      },
      source,
    )
    pumps.push(pump)
    await pump.start(() => {})
    await waitUntil(() => pump.getSnapshot()?.bufferDepth === 3, "buffer did not fill")
    return { pump, events, writes, state: () => persisted }
  }

  it("awaits explicit handoff, blocks late ACK and later completion, then advances the contiguous prefix", async () => {
    const barrier = deferred()
    let calls = 0
    const f = await fixture(async () => {
      calls++
      await barrier.promise
    })
    await f.pump.reserve(3)
    const failed = f.pump.fail([f.events[0]!.eventId])
    await waitUntil(() => calls === 1, "handoff not called")
    await f.pump.acknowledge(f.events.map((e) => e.eventId))
    expect(f.writes).toEqual([])
    await new Promise((resolve) => setTimeout(resolve, 60))
    expect(calls).toBe(1)
    expect(f.writes).toEqual([])
    barrier.resolve()
    await failed
    expect(f.state().eventId).toBe(f.events[2]!.eventId)
  })

  it("gates retry exhaustion on the same durable handler", async () => {
    const barrier = deferred()
    let calls = 0
    const f = await fixture(async () => {
      calls++
      await barrier.promise
    })
    await f.pump.reserve(3)
    await waitUntil(() => calls === 1, "exhaustion handoff not called")
    expect(f.writes).toEqual([])
    barrier.resolve()
    await waitUntil(() => f.state().eventId === f.events[2]!.eventId, "no progress after durable handoff")
  })

  for (const mode of ["rejection", "timeout", "accepted-response-lost"] as const) {
    it(`fails closed and replays after ${mode}`, async () => {
      let calls = 0
      const f = await fixture(async () => {
        calls++
        if (mode === "rejection") throw new Error("capture rejected")
        await new Promise<void>(() => {})
      }, 30)
      await f.pump.reserve(3)
      await expect(f.pump.fail([f.events[0]!.eventId])).rejects.toThrow()
      expect(calls).toBe(1)
      expect(f.writes).toEqual([])
      expect(f.pump.isRunning).toBe(false)
      const replay = await startPump(
        f.events,
        { getState: f.state, setState: () => {} },
        new ExclusiveResumeSource(f.events),
      )
      expect((await replay.reserve(3)).map((e) => e.eventId)).toEqual(f.events.map((e) => e.eventId))
    })
  }

  it("stop aborts pending handoff promptly and late success cannot complete a restarted same-ID item", async () => {
    const barrier = deferred()
    let signal: AbortSignal | undefined
    const f = await fixture(async (_events, context) => {
      signal = context.signal
      await barrier.promise
    })
    await f.pump.reserve(3)
    const failed = f.pump.fail([f.events[0]!.eventId]).catch(() => {})
    await waitUntil(() => !!signal, "handoff not called")
    f.pump.stop()
    expect(signal?.aborted).toBe(true)
    await failed
    const replay = await startPump(
      f.events,
      { getState: f.state, setState: () => {} },
      new ExclusiveResumeSource(f.events),
    )
    await replay.reserve(3)
    barrier.resolve()
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(f.writes).toEqual([])
    expect(replay.getSnapshot()?.checkpointQueueDepth).toBe(3)
  })
  it("awaitable stop aborts pending capture without checkpointing it", async () => {
    let signal: AbortSignal | undefined
    const f = await fixture(async (_events, context) => {
      signal = context.signal
      await new Promise<void>(() => {})
    })
    await f.pump.reserve(3)
    const failed = f.pump.fail([f.events[0]!.eventId]).catch(() => {})
    await waitUntil(() => !!signal, "handoff not called")
    await f.pump.stopAndWait()
    await failed
    expect(signal?.aborted).toBe(true)
    expect(f.writes).toEqual([])
  })

  for (const rejects of [false, true]) {
    it(`awaitable stop settles an admitted checkpoint write (rejects=${rejects})`, async () => {
      const gate = deferred()
      let entered = false
      const f = await fixture(
        async () => {},
        200,
        async () => {
          entered = true
          await gate.promise
          if (rejects) throw new Error("synthetic checkpoint failure")
        },
      )
      await f.pump.reserve(3)
      const ack = f.pump.acknowledge([f.events[0]!.eventId]).catch(() => {})
      await waitUntil(() => entered, "checkpoint did not start")
      let settled = false
      try {
        const stopped = f.pump.stopAndWait().finally(() => {
          settled = true
        })
        // Attach the rejection handler before releasing the write.
        const outcome = stopped.then(
          () => "ok",
          () => "error",
        )
        await new Promise((resolve) => setTimeout(resolve, 10))
        expect(settled).toBe(false)
        gate.resolve()
        expect(await outcome).toBe(rejects ? "error" : "ok")
        expect(f.writes).toHaveLength(rejects ? 0 : 1)
      } finally {
        gate.resolve()
        await ack
      }
    })
  }
})

describe("durable startup boundary", () => {
  for (const invalid of ["missing-state", "missing-writer", "unavailable-bucket"] as const) {
    it(`rejects ${invalid} before consuming instead of falling back to now`, async () => {
      const events = [event(0)]
      let reads = 0
      class Source extends OnePageSource {
        override getClosestTimeBucket(bucket?: string): Promise<string> {
          return Promise.resolve(invalid === "unavailable-bucket" ? "20260924120000" : (bucket ?? "20260923120000"))
        }
        override getEvents(): Promise<EventListOutput> {
          reads++
          return super.getEvents()
        }
      }
      const pump = FlowcoreDataPump.create(
        {
          auth: AUTH,
          dataSource: DATA_SOURCE,
          stateManager: {
            getState: () => (invalid === "missing-state" ? null : { timeBucket: events[0]!.timeBucket }),
            setState: invalid === "missing-writer" ? undefined : () => {},
          },
          terminalHandoff: { timeoutMs: 100, handler: async () => {} },
          notifier: { type: "poller", intervalMs: 60000 },
        },
        new Source(events),
      )
      pumps.push(pump)
      await expect(pump.start(() => {})).rejects.toThrow()
      expect(reads).toBe(0)
    })
  }
})
