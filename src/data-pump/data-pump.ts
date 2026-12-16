import { utc } from "@date-fns/utc"
import type { FlowcoreEvent } from "@flowcore/sdk"
import { TimeUuid } from "@flowcore/time-uuid"
import { format, startOfHour } from "date-fns"
import { FlowcoreDataSource } from "./data-source.ts"
import { metrics, ReplayStageObserver } from "./metrics.ts"
import { FlowcoreNotifier } from "./notifier.ts"
import { PulseEmitter, type PulseSnapshot } from "./pulse.ts"
import type {
  FlowcoreDataPumpAuth,
  FlowcoreDataPumpDataSource,
  FlowcoreDataPumpProcessor,
  FlowcoreDataPumpState,
  FlowcoreDataPumpStateManager,
  FlowcoreLogger,
} from "./types.ts"

const textEncoder = new TextEncoder()

function resolveReadLag(lag: FlowcoreDataPumpOptions["readLagMs"]) {
  if (lag === "auto") return { readLagMs: 1000, automaticReadLag: true }
  if (typeof lag === "object") {
    if (
      lag === null ||
      Array.isArray(lag) ||
      Object.keys(lag).length !== 2 ||
      !Object.hasOwn(lag, "mode") ||
      !Object.hasOwn(lag, "maxMs") ||
      lag.mode !== "auto" ||
      !Number.isSafeInteger(lag.maxMs) ||
      lag.maxMs < 1 ||
      lag.maxMs > 3_600_000
    ) {
      throw new RangeError('Automatic readLagMs requires exactly mode "auto" and an integer maxMs from 1 to 3600000')
    }
    return { readLagMs: lag.maxMs, automaticReadLag: true }
  }
  if (lag !== undefined && (!Number.isSafeInteger(lag) || lag < 0 || lag > 3_600_000)) {
    throw new RangeError("readLagMs must be an Automatic setting or an integer between 0 and 3600000")
  }
  return { readLagMs: lag ?? 0, automaticReadLag: false }
}

// Use the original request time for admission, but count time spent fetching
// toward the wait. Clock skew must never schedule a timer longer than maxMs.
function automaticWait(timestamp: number, maxMs: number) {
  return Math.min(maxMs, Math.max(0, timestamp + maxMs - Date.now()))
}

// Event Source pages are ascending. Check just the tail on historical pages,
// then binary search a mixed page without parsing every deferred UUID.
function beforeCutoff(page: FlowcoreEvent[], cutoff: number, inclusive = false): FlowcoreEvent[] {
  const recent = (i: number) => {
    const time = TimeUuid.fromString(page[i].eventId).getDate().getTime()
    return inclusive ? time > cutoff : time >= cutoff
  }
  let end = page.length - 1
  if (end < 0 || !recent(end)) return page
  let start = 0
  while (start < end) {
    const mid = Math.floor((start + end) / 2)
    if (recent(mid)) end = mid
    else start = mid + 1
  }
  return page.slice(0, start)
}

interface FlowcoreDataPumpNotifierNatsOptions {
  type: "nats"
  servers: string[]
}

interface FlowcoreDataPumpNotifierWebsocketOptions {
  type: "websocket"
  /** Default true. False requires a server supporting subprotocol authentication. */
  allowQueryFallback?: boolean
}

interface FlowcoreDataPumpNotifierPollerOptions {
  type: "poller"
  /**
   * The interval in milliseconds to poll the data pump state (min 1000 ms)
   */
  intervalMs: number
}

type FlowcoreDataPumpNotifierOptions =
  | FlowcoreDataPumpNotifierNatsOptions
  | FlowcoreDataPumpNotifierWebsocketOptions
  | FlowcoreDataPumpNotifierPollerOptions

export interface FlowcoreDataPumpOptions {
  /** Opt-in durable gate. Rejection/timeout stops this pump without completing failed sources.
   * Handler resolution must mean confirmed durable acceptance. No automatic handoff retry.
   * stop() aborts the signal; ambiguous acceptance may be replayed at least once.
   */
  terminalHandoff?: {
    timeoutMs: number
    handler: (
      events: FlowcoreEvent[],
      context: { signal: AbortSignal; reason: "explicit-fail" | "retry-exhausted" },
    ) => Promise<void>
  }
  auth: FlowcoreDataPumpAuth
  dataSource: FlowcoreDataPumpDataSource
  stateManager: FlowcoreDataPumpStateManager
  /** Defer and reread recent time UUIDs before advancing. Zero (default) disables the lag. */
  readLagMs?: "auto" | number | { mode: "auto"; maxMs: number }
  bufferSize?: number
  maxRedeliveryCount?: number
  achknowledgeTimeoutMs?: number
  includeSensitiveData?: boolean
  processor?: FlowcoreDataPumpProcessor
  notifier?: FlowcoreDataPumpNotifierOptions
  logger?: FlowcoreLogger
  stopAt?: Date
  /**
   * Start the pump with delivery already paused.
   *
   * Use this to restore a pause that is stored somewhere durable. Calling `pause()`
   * after `start()` would let the pump deliver events in the gap between the two.
   * Ignored when no `processor` is configured, for the same reason as {@link FlowcoreDataPump.pause}.
   */
  paused?: boolean
  baseUrlOverride?: string
  noTranslation?: boolean
  directMode?: boolean
  pulse?: {
    url: string
    intervalMs?: number
    pathwayId: string
    sourceId?: string
    /** Log level for successful pulses. Defaults to 'debug'. */
    successLogLevel?: "debug" | "info" | "warn" | "error"
    /** Log level for pulse failures. Defaults to 'warn'. */
    failureLogLevel?: "debug" | "info" | "warn" | "error"
  }
}

interface FlowcoreDataPumpInnerOptions {
  readLagMs: number
  automaticReadLag: boolean
  bufferSize: number
  bufferThreshold: number
  maxRedeliveryCount: number
  achknowledgeTimeoutMs: number
  includeSensitiveData: boolean
  processor?: FlowcoreDataPumpProcessor
  stopAt?: Date
  terminalHandoff?: FlowcoreDataPumpOptions["terminalHandoff"]
}

interface FlowcoreDataPumpBufferItem {
  event: FlowcoreEvent
  checkpointItem: FlowcoreDataPumpCheckpointItem
  status: "open" | "reserved" | "terminal"
  terminalTask?: Promise<void>
  deliveryCount: number
  payloadSizeBytes: number
  eventSizeBytes?: number
  deliveryId?: string
}

interface FlowcoreDataPumpCheckpointItem {
  state: FlowcoreDataPumpState
  completed: boolean
}

interface FlowcoreDataPumpBufferStats {
  eventCount: number
  eventReservedCount: number
  eventSizeBytes: number
}

export class FlowcoreDataPump {
  /** Capability checked by consumers that require the durable opt-in contract. */
  public static readonly durableTerminalHandoffVersion = 1
  private terminalError?: Error
  private terminalFailureCallback?: (error: Error) => void
  private readonly terminalControllers = new Set<AbortController>()
  /** Runtime capability for consumers that must reject unsupported lag requests. */
  public static readonly supportsReadLag = true
  public static readonly supportsAutoReadLagMax = true

  private nextCursor?: string
  private running = false
  private startupToken?: symbol
  // Delivery pause. Independent of `running`: a paused pump keeps fetching, keeps its
  // buffer, keeps its cursor and keeps emitting pulses — it only stops handing events
  // to the processor. The flag is sticky across `restart()` and `stop()`/`start()`, so
  // a repositioned or bounced pump stays paused until `resume()` is called.
  private paused = false
  private restartTo?: FlowcoreDataPumpState
  // Invalidates delivery work that crossed a stop/restart boundary. Event IDs
  // can reappear during replay, so `running` alone cannot identify the owner.
  private processLoopGeneration = 0
  private activeProcessLoopGeneration?: number
  private processLoopBackoffGeneration?: number
  private processLoopRestartTimer?: ReturnType<typeof setTimeout>
  private abortController?: AbortController
  private buffer: FlowcoreDataPumpBufferItem[] = []
  private checkpointQueue: FlowcoreDataPumpCheckpointItem[] = []
  private checkpointWriteTail: Promise<void> = Promise.resolve()
  private bufferState: FlowcoreDataPumpState
  private stopAtState?: FlowcoreDataPumpState
  private isLive = false
  private readLagUntilMs?: number
  private finallyFailedHandler?: (events: FlowcoreEvent[]) => Promise<void> | void
  private pulseEmitter?: PulseEmitter
  private startedAt = 0
  private acknowledgedCount = 0
  private failedCount = 0
  private pulledCount = 0
  private processLoopRestartAttempts = 0
  private mainLoopRestartAttempts = 0
  private readonly replayObserver: ReplayStageObserver
  private readonly bufferStats = new Map<string, FlowcoreDataPumpBufferStats>()
  private bufferReservedCount = 0
  private bufferSizeBytes = 0
  private gaugePublicationScheduled = false

  private constructor(
    public readonly dataSource: FlowcoreDataSource,
    private readonly notifier: FlowcoreNotifier,
    private stateManager: FlowcoreDataPumpStateManager,
    private readonly options: FlowcoreDataPumpInnerOptions,
    private readonly logger?: FlowcoreLogger,
  ) {
    this.replayObserver = new ReplayStageObserver(metrics, {
      tenant: this.dataSource.tenant,
      data_core: this.dataSource.dataCore,
      flow_type: this.dataSource.flowType,
    })
    for (const eventType of this.dataSource.eventTypes) {
      this.bufferStats.set(eventType, { eventCount: 0, eventReservedCount: 0, eventSizeBytes: 0 })
    }
    this.bufferState = {
      timeBucket: format(startOfHour(utc(new Date())), "yyyyMMddHH0000"),
      eventId: TimeUuid.now().toString(),
    }
  }

  /**
   * Whether delivery to the processor is currently paused.
   * A paused pump is still running: it fetches, buffers and pulses.
   */
  public get isPaused(): boolean {
    return this.paused
  }

  public get isRunning(): boolean {
    return this.running
  }

  public getSnapshot(): PulseSnapshot | null {
    if (!this.running) return null
    return {
      pathwayId: this.pulseEmitter ? "" : "", // set by caller
      flowType: this.dataSource.flowType,
      timeBucket: this.bufferState.timeBucket,
      eventId: this.bufferState.eventId,
      isLive: this.isLive,
      ...(this.readLagUntilMs !== undefined && { readLagUntilMs: this.readLagUntilMs }),
      paused: this.paused,
      bufferDepth: this.buffer.length,
      bufferReserved: this.bufferReservedCount,
      bufferSizeBytes: this.bufferSizeBytes,
      checkpointQueueDepth: this.checkpointQueue.length,
      acknowledgedTotal: this.acknowledgedCount,
      failedTotal: this.failedCount,
      pulledTotal: this.pulledCount,
      uptimeMs: this.startedAt ? Date.now() - this.startedAt : 0,
    }
  }

  public static create(options: FlowcoreDataPumpOptions, dataSourceOverride?: FlowcoreDataSource): FlowcoreDataPump {
    if (
      options.terminalHandoff &&
      (!Number.isInteger(options.terminalHandoff.timeoutMs) ||
        options.terminalHandoff.timeoutMs < 1 ||
        options.terminalHandoff.timeoutMs > 300_000)
    ) {
      throw new Error("terminalHandoff.timeoutMs must be an integer between 1 and 300000")
    }
    const { readLagMs, automaticReadLag } = resolveReadLag(options.readLagMs)
    if ("apiKey" in options.auth && !options.auth.apiKeyId) {
      const parts = options.auth.apiKey.split("_")
      if (parts.length !== 3 || parts[0] !== "fc") {
        throw new Error("Invalid API key")
      }
      options.auth.apiKeyId = parts[1]
    }

    const dataSource =
      dataSourceOverride ??
      new FlowcoreDataSource({
        auth: options.auth,
        dataSource: options.dataSource,
        baseUrlOverride: options.baseUrlOverride,
        noTranslation: options.noTranslation,
        directMode: options.directMode,
      })
    const notifier = new FlowcoreNotifier({
      auth: options.auth,
      dataSource: options.dataSource,
      natsServers: options.notifier?.type === "nats" ? options.notifier.servers : undefined,
      pollerIntervalMs: options.notifier?.type === "poller" ? options.notifier.intervalMs : undefined,
      allowQueryFallback: options.notifier?.type === "websocket" ? options.notifier.allowQueryFallback : undefined,
      logger: options.logger,
      directMode: options.directMode,
      noTranslation: options.noTranslation,
    })
    const pump = new FlowcoreDataPump(
      dataSource,
      notifier,
      options.stateManager,
      {
        readLagMs,
        automaticReadLag,
        bufferSize: options.bufferSize ?? 1000,
        bufferThreshold: Math.ceil((options.bufferSize ?? 1000) * 0.1),
        maxRedeliveryCount: options.maxRedeliveryCount ?? 3,
        achknowledgeTimeoutMs: options.achknowledgeTimeoutMs ?? 5_000,
        includeSensitiveData: options.includeSensitiveData ?? false,
        processor: options.processor,
        stopAt: options.stopAt,
        terminalHandoff: options.terminalHandoff,
      },
      options.logger,
    )

    // Restore a durable pause BEFORE start(), so no event is delivered in the gap
    // between construction and a post-start `pause()` call.
    if (options.paused && options.processor) {
      pump.paused = true
    }

    if (options.pulse) {
      const pathwayId = options.pulse.pathwayId
      const sourceId = options.pulse.sourceId
      pump.pulseEmitter = new PulseEmitter(
        {
          url: options.pulse.url,
          intervalMs: options.pulse.intervalMs,
          auth: options.auth,
          logger: options.logger,
          successLogLevel: options.pulse.successLogLevel,
          failureLogLevel: options.pulse.failureLogLevel,
        },
        () => {
          const snapshot = pump.getSnapshot()
          if (snapshot) {
            snapshot.pathwayId = pathwayId
            snapshot.sourceId = sourceId
          }
          return snapshot
        },
      )
    }

    return pump
  }

  // The bucket index can lag the first write of an hour. Don't jump over
  // the hour containing the cutoff, or rewind a newer explicit start.
  private resumeBucket(requested: string | undefined, indexed: string | null): string {
    const fallback = indexed ?? format(startOfHour(utc(new Date())), "yyyyMMddHH0000")
    if (!requested || !this.options.readLagMs) return fallback
    const cutoffHour = format(startOfHour(utc(new Date(Date.now() - this.options.readLagMs))), "yyyyMMddHH0000")
    if (requested >= cutoffHour) return requested
    return fallback > cutoffHour ? cutoffHour : fallback
  }

  public async start(callback?: (error?: Error) => void): Promise<void> {
    if (this.running || this.startupToken) {
      throw new Error("Data pump already running or starting")
    }
    // Reserve synchronously. stop() invalidates this generation even before running.
    const token = (this.startupToken = Symbol("startup"))
    try {
      if (this.options.terminalHandoff) await this.checkpointWriteTail.catch(() => {})
      if (this.startupToken !== token) return
      this.terminalError = undefined
      this.terminalFailureCallback = undefined
      const currentState = await this.stateManager.getState()
      if (this.startupToken !== token) return
      if (this.options.terminalHandoff && !this.stateManager.setState) {
        throw new Error("Durable terminal handoff requires a writable checkpoint manager")
      }
      const strict = this.options.terminalHandoff !== undefined || this.stateManager.requireExactResumeBucket === true
      if (strict && !currentState) throw new Error("Required resume bucket state is absent")
      const timeBucket = currentState
        ? await this.dataSource.getClosestTimeBucket(currentState.timeBucket)
        : format(startOfHour(utc(new Date())), "yyyyMMddHH0000")
      if (this.startupToken !== token) return
      if (strict && timeBucket !== currentState?.timeBucket) {
        throw new Error("Required resume bucket is unavailable; refusing fallback or history skip")
      }
      let stopAtState: FlowcoreDataPumpState | undefined
      if (this.options.stopAt) {
        const stopAt = this.options.stopAt
        const stopHour = format(startOfHour(utc(stopAt)), "yyyyMMddHH0000")
        const stopBucket = await this.dataSource.getClosestTimeBucket(stopHour, true)
        if (this.startupToken !== token) return
        stopAtState = {
          timeBucket: this.resumeBucket(stopHour, stopBucket),
          eventId: TimeUuid.fromDate(stopAt).toString(),
        }
      }
      // No activation, cursor mutation, metrics or pulse until every await is fenced.
      this.bufferState = {
        timeBucket: this.resumeBucket(currentState?.timeBucket, timeBucket),
        eventId: currentState ? currentState.eventId : TimeUuid.now().toString(),
      }
      this.stopAtState = stopAtState
      this.isLive = false
      this.running = true
      this.startedAt = Date.now()
      this.nextCursor = undefined
      this.updateMetricsGauges(true)
      this.pulseEmitter?.start()
    } finally {
      // An older cancelled call must not release a newer startup's reservation.
      if (this.startupToken === token) this.startupToken = undefined
    }

    if (this.options.processor) {
      this.startProcessLoop()
    }

    if (!callback) {
      await this.loop()
      if (this.terminalError) throw this.terminalError
      return
    }

    let notified = false
    const complete = (error?: Error) => {
      if (notified) return
      notified = true
      callback(error)
    }
    this.terminalFailureCallback = complete
    this.startMainLoop(complete)
  }

  private startMainLoop(callback?: (error?: Error) => void): void {
    this.loop()
      .then(() => {
        this.mainLoopRestartAttempts = 0
        callback?.(this.terminalError)
      })
      .catch((error) => {
        this.logger?.error("Error in fetch loop", { error })
        if (!this.running) {
          callback?.(error)
          return
        }
        this.mainLoopRestartAttempts++
        const delay = Math.min(1_000 * Math.pow(2, this.mainLoopRestartAttempts - 1), 30_000)
        this.logger?.warn(`Restarting fetch loop in ${delay}ms (attempt ${this.mainLoopRestartAttempts})`)
        setTimeout(() => {
          if (!this.running) {
            callback?.(error)
            return
          }
          this.startMainLoop(callback)
        }, delay)
      })
  }

  public restart(state: FlowcoreDataPumpState, stopAt?: Date | null): void {
    if (typeof state.timeBucket !== "string" || !state.timeBucket.match(/^\d{14}$/)) {
      throw new Error(`Invalid timebucket: ${state.timeBucket}`)
    }
    this.restartTo = state
    if (stopAt !== undefined) {
      this.options.stopAt = stopAt ?? undefined
    }
    this.isLive = false
    this.stop(true)
  }

  /**
   * Pause delivery to the processor.
   *
   * The fetch loop keeps running and tops the buffer up to `bufferSize`, then blocks on
   * normal backpressure. The buffer, the cursor and the pulse emitter are untouched, so
   * the control plane still sees a live pump. An in-flight batch finishes its handler
   * and acknowledges, so the checkpoint stays accurate and nothing is redelivered
   * needlessly.
   *
   * Idempotent. A paused pump holds up to `bufferSize` events in memory.
   */
  public pause(): void {
    if (!this.options.processor) {
      // Pause governs the processor. A puller-mode pump has none, so reporting
      // `paused: true` on the pulse would be a false claim about a pump that still
      // hands out events through `reserve()`.
      this.logger?.warn("pause() ignored: this pump has no processor. Stop calling reserve() instead.")
      return
    }
    if (this.paused) return
    this.paused = true
    this.logger?.info("Data pump paused")
    // Wake a process loop parked in `waitForEvents` so it exits promptly instead of
    // lingering until the next event arrives. Public waiters are left alone.
    this.notifyEventWaiters(false)
  }

  /**
   * Resume delivery to the processor from the exact position where {@link pause} stopped it.
   * Idempotent.
   */
  public resume(): void {
    if (!this.paused) return
    this.paused = false
    // Clear any armed process-loop backoff. Without this, a pump that was failing
    // before the pause stays dark for up to 30s after resume, which reads exactly
    // like the "alive but never delivers" outage operators are trained to fear.
    if (this.processLoopRestartTimer) {
      clearTimeout(this.processLoopRestartTimer)
      this.processLoopRestartTimer = undefined
    }
    this.processLoopBackoffGeneration = undefined
    this.processLoopRestartAttempts = 0
    this.logger?.info("Data pump resumed")
    this.ensureProcessLoop()
  }

  public stop(isRestart = false): void {
    this.startupToken = undefined
    this.running = false
    for (const controller of this.terminalControllers) controller.abort()
    this.terminalControllers.clear()
    this.processLoopGeneration++
    this.activeProcessLoopGeneration = undefined
    this.processLoopBackoffGeneration = undefined
    if (this.processLoopRestartTimer) {
      clearTimeout(this.processLoopRestartTimer)
      this.processLoopRestartTimer = undefined
    }
    this.processLoopRestartAttempts = 0
    this.mainLoopRestartAttempts = 0
    this.buffer = []
    this.checkpointQueue = []
    this.notifyBufferEmpty()
    this.resetBufferStats()
    this.updateMetricsGauges(true)
    this.pulseEmitter?.stop()
    this.readLagUntilMs = undefined
    this.abortController?.abort()
    this.waiterBufferThreshold?.()
    this.notifyEventWaiters(!isRestart)
  }

  /** Stop admission, abort terminal capture, and settle already admitted checkpoint writes.
   * This does not claim to cancel accepted remote work or complete pending sources.
   * The application owns its transport/processor tasks and an outer shutdown deadline.
   * A failed checkpoint write rejects; an unresolved write remains bounded by that deadline.
   */
  public async stopAndWait(): Promise<void> {
    const terminalTasks = this.buffer.flatMap((item) => (item.terminalTask ? [item.terminalTask] : []))
    this.stop()
    // stop() aborts these tasks; their sources intentionally remain unfinished.
    await Promise.allSettled(terminalTasks)
    await this.checkpointWriteTail
  }

  private updateState(state?: FlowcoreDataPumpState): Promise<void> | void {
    const stateManager = this.stateManager
    const generation = this.processLoopGeneration
    if (!stateManager.setState || !state) {
      return
    }
    const write = this.checkpointWriteTail
      .catch(() => {})
      .then(() => {
        if (!this.options.terminalHandoff)
          return this.replayObserver.observeCheckpoint(() => stateManager.setState!({ ...state }))
        if (!this.isCurrentProcessLoop(generation)) return
        return Promise.resolve()
          .then(() => this.replayObserver.observeCheckpoint(() => stateManager.setState!({ ...state })))
          .catch((error) => {
            if (this.isCurrentProcessLoop(generation)) this.stopAfterTerminalError(error)
            throw error
          })
      })
    this.checkpointWriteTail = write
    return write
  }

  private async waitForReadLag(ms: number): Promise<void> {
    if (ms <= 0) return
    const controller = (this.abortController = new AbortController())
    this.readLagUntilMs = Date.now() + ms
    try {
      await this.replayObserver.observeIdle(
        "no_events",
        () =>
          new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, ms)
            controller.signal.addEventListener(
              "abort",
              () => {
                clearTimeout(timer)
                resolve()
              },
              { once: true },
            )
          }),
      )
    } finally {
      if (this.abortController === controller) this.readLagUntilMs = undefined
    }
  }

  private async loop(): Promise<void> {
    const { readLagMs, automaticReadLag } = this.options
    const generation = this.processLoopGeneration
    do {
      if (generation !== this.processLoopGeneration) break
      this.ensureProcessLoop()
      // Completed events after an unfinished gap stay in the checkpoint queue until
      // the gap closes. Count them against the fetch window so arbitrary out-of-order
      // acknowledgements cannot grow the in-memory frontier without bound.
      const amountToFetch = this.options.bufferSize - this.checkpointQueue.length

      if (amountToFetch <= 0) {
        this.logger?.info("Buffer is full, waiting for space")
        await this.replayObserver.observeIdle("buffer_full", () => this.waitForBufferThreshold())
        continue
      }

      this.logger?.debug(`fetching ${amountToFetch} events from ${this.bufferState.timeBucket}(${this.nextCursor})`)

      // Capture before the request. Rows that age into the window while the response
      // is in flight still need a fresh read. Keep the entire cutoff millisecond together.
      const readAt = readLagMs ? Date.now() : 0
      const cutoff = readAt - readLagMs
      const { events: page, nextCursor } = await this.replayObserver.observeFetch(() =>
        this.dataSource.getEvents(
          this.bufferState,
          amountToFetch,
          this.stopAtState?.eventId,
          this.nextCursor,
          this.options.includeSensitiveData,
        ),
      )

      if (!this.running || generation !== this.processLoopGeneration) {
        break
      }

      this.logger?.debug(`fetched ${page.length} events`)

      const events = readLagMs ? beforeCutoff(page, cutoff, automaticReadLag) : page
      const deferred = events.length < page.length

      this.pulledCount += events.length
      this.mainLoopRestartAttempts = 0
      this.addEventsToBuffer(events)
      // A full page's continuation points *past* the withheld rows. Resume
      // exclusively after the last admitted ID instead, even across pages.
      this.nextCursor = deferred ? undefined : nextCursor
      this.updateMetricsGauges()

      events.length && this.notifyEventWaiters()

      this.bufferState.eventId = events[events.length - 1]?.eventId ?? this.bufferState.eventId

      if (deferred) {
        // Coalesce arrivals. Preserve the normal live cooldown on short pages
        // with progress and throttle retries for IDs ahead of our clock.
        const newest = TimeUuid.fromString(page[page.length - 1].eventId)
          .getDate()
          .getTime()
        if (automaticReadLag) {
          await this.waitForReadLag(automaticWait(newest, readLagMs))
        } else {
          const cooldown = readLagMs < 1000 && events.length > 0 && !nextCursor ? 1000 : 0
          const remaining = newest + readLagMs + 1 - Date.now()
          await this.waitForReadLag(newest > readAt ? 1000 : Math.max(cooldown, remaining))
        }
        continue
      }

      if (
        this.stopAtState?.timeBucket &&
        this.bufferState.timeBucket >= this.stopAtState.timeBucket &&
        !events.length
      ) {
        if (readLagMs && this.stopAtState.eventId) {
          const stopTime = TimeUuid.fromString(this.stopAtState.eventId).getDate().getTime()
          if (automaticReadLag ? stopTime > cutoff : stopTime >= cutoff) {
            await this.waitForReadLag(
              automaticReadLag ? automaticWait(stopTime, readLagMs) : Math.min(1000, stopTime - cutoff + 1),
            )
            continue
          }
        }
        this.logger?.info("Stopping at stopAt state")
        const completionGeneration = this.processLoopGeneration
        await this.waitForBufferEmpty()
        if (this.terminalError) throw this.terminalError
        if (!this.isCurrentProcessLoop(completionGeneration)) break
        // ACK removes the final item before its asynchronous store settles.
        // Keep this generation alive until that write finishes, and propagate
        // failure before a completion callback can let the application exit.
        await this.checkpointWriteTail
        if (!this.isCurrentProcessLoop(completionGeneration)) break
        this.stop()
        break
      }

      if (!this.nextCursor) {
        const indexed = await this.dataSource.getNextTimeBucket(this.bufferState.timeBucket)
        if (!this.running || generation !== this.processLoopGeneration) {
          break
        }
        // Ignore a future indexed bucket until its hour. Otherwise it can turn
        // an idle source into a poller that wakes every readLagMs.
        const currentHour = format(startOfHour(utc(new Date())), "yyyyMMddHH0000")
        const timeBucket = readLagMs && indexed && indexed > currentHour ? null : indexed
        const targetBucket = timeBucket ?? currentHour
        if (readLagMs && targetBucket > this.bufferState.timeBucket) {
          // Even an empty page cannot close the hour until a read starts after
          // its last possible event has aged out. The bucket index can be ahead.
          const cutoffHour = format(startOfHour(utc(new Date(cutoff))), "yyyyMMddHH0000")
          if (this.bufferState.timeBucket >= cutoffHour) {
            const bucket = this.bufferState.timeBucket
            const endOfBucket = Date.UTC(
              +bucket.slice(0, 4),
              +bucket.slice(4, 6) - 1,
              +bucket.slice(6, 8),
              +bucket.slice(8, 10) + 1,
            )
            await this.waitForReadLag(
              automaticReadLag ? automaticWait(endOfBucket, readLagMs) : endOfBucket + readLagMs - Date.now(),
            )
            continue
          }
          if (targetBucket > cutoffHour) {
            this.bufferState.timeBucket = cutoffHour
            continue
          }
        }
        if (timeBucket) {
          this.bufferState.timeBucket = timeBucket
        } else {
          const previousTimeBucket = this.bufferState.timeBucket
          this.bufferState.timeBucket = targetBucket
          if (previousTimeBucket === this.bufferState.timeBucket && !events.length) {
            this.isLive = true
            this.logger?.debug("Going live...")
            this.abortController = new AbortController()
            await this.replayObserver.observeIdle("no_events", () => this.notifier.wait(this.abortController!.signal))
          } else if (this.isLive) {
            await this.replayObserver.observeIdle(
              "no_events",
              () => new Promise((resolve) => setTimeout(resolve, 1000)),
            )
          }
        }
      }
    } while (this.running)

    if (this.restartTo) {
      try {
        await this.dataSource.getTimeBuckets(true)
        this.restartTo.timeBucket = this.resumeBucket(
          this.restartTo.timeBucket,
          await this.dataSource.getClosestTimeBucket(this.restartTo.timeBucket),
        )
        this.nextCursor = undefined
        this.bufferState = this.restartTo
        this.restartTo = undefined
        this.running = true
        // `stop(true)` cleared `running` and stopped the pulse emitter, and the
        // process loop exits whenever `running` is false. Only `start()` used
        // to bring them back, so a pump restarted while it was delivering kept
        // pulling events and never delivered or checkpointed again — it looked
        // alive from the outside. The old loop exits through its generation
        // guard before a replacement takes ownership.
        this.ensureProcessLoop()
        this.pulseEmitter?.start()
        return this.loop()
      } catch (error) {
        this.logger?.error("Failed to consume restartTo, dropping it", { error })
        this.restartTo = undefined
        this.notifyEventWaiters()
        return
      }
    }

    this.logger?.info("Data pump stopped")
  }

  // #region Puller

  public reserve(amount: number): Promise<FlowcoreEvent[]> {
    return this.reserveInternal(amount)
  }

  private async reserveInternal(amount: number, generation?: number): Promise<FlowcoreEvent[]> {
    if (!this.running || (generation !== undefined && generation !== this.processLoopGeneration)) {
      return []
    }
    // Process-loop reservations stop at a pause. Public `reserve()` callers are not
    // affected — pause governs the processor, not the puller API.
    if (generation !== undefined && this.paused) {
      return []
    }
    const events: FlowcoreEvent[] = []
    const deliveryId = crypto.randomUUID()

    for (const event of this.buffer) {
      if (event.status === "open") {
        event.status = "reserved"
        event.deliveryId = deliveryId
        event.deliveryCount++
        this.updateReservedStats(event, 1)
        events.push(event.event)
        event.eventSizeBytes ??= textEncoder.encode(JSON.stringify(event.event)).byteLength
        this.incMetricsCounter("pulled", event.event.eventType, event.eventSizeBytes)
        if (events.length === amount) {
          break
        }
      }
    }

    if (!events.length) {
      await this.waitForEvents(generation)
      return this.reserveInternal(amount, generation)
    }

    this.updateMetricsGauges()

    setTimeout(() => {
      void this.reOpen(
        events.map((event) => event.eventId),
        deliveryId,
      ).catch((error) => {
        this.logger?.error("Failed to reopen events after acknowledgement timeout", { error })
      })
    }, this.options.achknowledgeTimeoutMs)

    return events
  }

  public onFinalyFailed(handler: (events: FlowcoreEvent[]) => Promise<void> | void) {
    this.finallyFailedHandler = handler
  }

  public async acknowledge(eventIds: string[]) {
    if (!this.running) {
      return
    }
    const eventIdSet = new Set(eventIds)
    const checkpoint = this.replayObserver.observeAcknowledgement(() => {
      const acknowledgedItems: FlowcoreDataPumpCheckpointItem[] = []
      this.buffer = this.buffer.filter((event) => {
        if (event.status !== "terminal" && eventIdSet.has(event.event.eventId)) {
          this.incMetricsCounter("acknowledged", event.event.eventType, 1)
          this.acknowledgedCount++
          acknowledgedItems.push(event.checkpointItem)
          this.removeFromBufferStats(event)
          return false
        }
        return true
      })

      const checkpoint = this.completeCheckpointItems(acknowledgedItems)
      if (this.checkpointQueue.length <= this.options.bufferSize - this.options.bufferThreshold) {
        this.waiterBufferThreshold?.()
      }

      return checkpoint
    })

    this.updateMetricsGauges()

    try {
      await this.updateState(checkpoint)
    } finally {
      this.notifyBufferEmpty()
    }
  }

  public async fail(eventIds: string[]) {
    if (!this.running || !eventIds.length) {
      return
    }
    const eventIdSet = new Set(eventIds)
    if (this.options.terminalHandoff) {
      await this.handoffTerminalItems(
        this.buffer.filter((item) => eventIdSet.has(item.event.eventId)),
        "explicit-fail",
      )
      return
    }
    const failedEvents: FlowcoreEvent[] = []
    const failedItems: FlowcoreDataPumpCheckpointItem[] = []
    this.buffer = this.buffer.filter((event) => {
      if (eventIdSet.has(event.event.eventId)) {
        this.incMetricsCounter("failed", event.event.eventType, 1)
        this.failedCount++
        failedEvents.push(event.event)
        failedItems.push(event.checkpointItem)
        this.removeFromBufferStats(event)
        return false
      }
      return true
    })
    this.logger?.info(`Failed ${failedEvents.length} events`)

    try {
      await this.completeTerminalFailures(failedItems, [() => this.options.processor?.failedHandler?.(failedEvents)])
    } finally {
      this.notifyBufferEmpty()
    }
  }

  private async reOpen(eventIds: string[], deliveryId: string) {
    const eventIdSet = new Set(eventIds)
    if (this.options.terminalHandoff) {
      const expired = this.buffer.filter(
        (item) => item.status === "reserved" && item.deliveryId === deliveryId && eventIdSet.has(item.event.eventId),
      )
      const terminal = expired.filter(
        (item) => this.options.maxRedeliveryCount > -1 && item.deliveryCount > this.options.maxRedeliveryCount,
      )
      for (const item of expired) {
        if (terminal.includes(item)) continue
        item.status = "open"
        item.deliveryId = undefined
        this.updateReservedStats(item, -1)
      }
      this.notifyEventWaiters()
      this.updateMetricsGauges()
      await this.handoffTerminalItems(terminal, "retry-exhausted")
      return
    }
    const failedEvents: FlowcoreEvent[] = []
    const failedItems: FlowcoreDataPumpCheckpointItem[] = []
    const reopenedEvents: FlowcoreEvent[] = []
    this.buffer = this.buffer.filter((event) => {
      if (event.deliveryId !== deliveryId || !eventIdSet.has(event.event.eventId)) {
        return true
      }
      if (this.options.maxRedeliveryCount > -1 && event.deliveryCount > this.options.maxRedeliveryCount) {
        this.incMetricsCounter("failed", event.event.eventType, 1)
        this.failedCount++
        failedEvents.push(event.event)
        failedItems.push(event.checkpointItem)
        this.removeFromBufferStats(event)
        return false
      }
      event.status = "open"
      event.deliveryId = undefined
      this.updateReservedStats(event, -1)
      reopenedEvents.push(event.event)
      return true
    })

    if (reopenedEvents.length) {
      this.updateMetricsGauges()
      this.logger?.info(`Reopened ${reopenedEvents.length} events`)
      this.notifyEventWaiters()
    }

    if (!failedEvents.length) {
      return
    }

    this.logger?.info(`Failed ${failedEvents.length} events`)

    try {
      await this.completeTerminalFailures(failedItems, [
        () => this.options.processor?.failedHandler?.(failedEvents),
        () => this.finallyFailedHandler?.(failedEvents),
      ])
    } finally {
      this.notifyBufferEmpty()
    }
  }

  // #endregion

  // #region Pusher

  /**
   * Guarantee a live process loop whenever the pump is running with a
   * processor. Called from the fetch loop, so a delivery loop that exited for
   * any reason — most importantly a restart, which clears `running` while the
   * loop is mid-batch — comes back within one fetch iteration instead of
   * leaving a pump that pulls but never delivers.
   */
  private ensureProcessLoop(): void {
    if (
      !this.options.processor ||
      !this.running ||
      this.paused ||
      this.activeProcessLoopGeneration === this.processLoopGeneration ||
      this.processLoopBackoffGeneration === this.processLoopGeneration
    ) {
      return
    }
    this.startProcessLoop()
  }

  private startProcessLoop(): void {
    const generation = this.processLoopGeneration
    if (
      !this.options.processor ||
      this.paused ||
      !this.isCurrentProcessLoop(generation) ||
      this.activeProcessLoopGeneration === generation ||
      this.processLoopBackoffGeneration === generation
    ) {
      return
    }
    this.activeProcessLoopGeneration = generation
    this.processLoop(generation)
      .then(() => {
        if (this.activeProcessLoopGeneration !== generation) return
        this.activeProcessLoopGeneration = undefined
        // The loop exits as soon as `running` goes false, or as soon as `paused`
        // is set. If the pump is running and unpaused by the time we get here, a
        // restart or a `resume()` landed while this loop was finishing its last
        // batch — resume delivery.
        //
        // LOAD-BEARING: this is what makes a `pause()` immediately followed by a
        // `resume()` safe. `resume()` calls `ensureProcessLoop()`, which no-ops
        // while `activeProcessLoopGeneration` is still held by a loop that has
        // returned but not yet unwound. This branch clears that flag and takes
        // ownership instead. Do not remove it.
        if (this.isCurrentProcessLoop(generation)) {
          this.startProcessLoop()
        }
      })
      .catch((error) => {
        if (this.activeProcessLoopGeneration !== generation) return
        this.activeProcessLoopGeneration = undefined
        this.logger?.error("Error in processor", { error })
        if (!this.isCurrentProcessLoop(generation)) return
        this.processLoopRestartAttempts++
        const delay = Math.min(1_000 * Math.pow(2, this.processLoopRestartAttempts - 1), 30_000)
        this.logger?.warn(`Restarting process loop in ${delay}ms (attempt ${this.processLoopRestartAttempts})`)
        this.processLoopBackoffGeneration = generation
        this.processLoopRestartTimer = setTimeout(() => {
          if (this.processLoopBackoffGeneration !== generation) return
          this.processLoopBackoffGeneration = undefined
          this.processLoopRestartTimer = undefined
          if (!this.isCurrentProcessLoop(generation)) return
          this.startProcessLoop()
        }, delay)
      })
  }

  private isCurrentProcessLoop(generation: number): boolean {
    return this.running && generation === this.processLoopGeneration
  }

  private async processLoop(generation: number) {
    while (this.isCurrentProcessLoop(generation)) {
      // Park on pause. `resume()` starts a fresh loop through `ensureProcessLoop`.
      if (this.paused) return
      try {
        const events = await this.reserveInternal(this.options.processor?.concurrency ?? 1, generation)
        if (!this.isCurrentProcessLoop(generation)) return
        // A pause landed while we were waiting for events. Re-check the guards.
        if (!events.length) continue
        await this.replayObserver.observeHandler(events, async () => {
          await this.options.processor?.handler(events)
        })
        if (!this.isCurrentProcessLoop(generation)) return
        await this.acknowledge(events.map((event) => event.eventId))
        this.processLoopRestartAttempts = 0
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : "Unknown error"
        this.logger?.error(`Failed to process events: ${errorMessage}`)
      }
    }
  }

  // #endregion

  // #region Metrics

  private addEventsToBuffer(events: FlowcoreEvent[]): void {
    for (const event of events) {
      const checkpointItem: FlowcoreDataPumpCheckpointItem = {
        state: { timeBucket: event.timeBucket, eventId: event.eventId },
        completed: false,
      }
      const item: FlowcoreDataPumpBufferItem = {
        event,
        checkpointItem,
        status: "open",
        deliveryCount: 0,
        payloadSizeBytes: textEncoder.encode(JSON.stringify(event.payload)).byteLength,
      }
      this.buffer.push(item)
      this.checkpointQueue.push(checkpointItem)
      this.bufferSizeBytes += item.payloadSizeBytes
      const stat = this.bufferStats.get(event.eventType)
      if (stat) {
        stat.eventCount++
        stat.eventSizeBytes += item.payloadSizeBytes
      }
    }
  }

  private completeCheckpointItems(items: FlowcoreDataPumpCheckpointItem[]): FlowcoreDataPumpState | undefined {
    // Completion is tied to the exact fetched item, not its reusable event ID.
    // A terminal-failure callback may outlive stop/restart; marking its captured
    // item cannot complete a same-ID item fetched into the new checkpoint queue.
    for (const item of items) item.completed = true

    let checkpoint: FlowcoreDataPumpState | undefined
    while (this.checkpointQueue[0]?.completed) {
      const completed = this.checkpointQueue.shift()!
      checkpoint = completed.state
    }
    return checkpoint
  }

  private stopAfterTerminalError(error: unknown): void {
    this.terminalError = error instanceof Error ? error : new Error("Durable terminal handoff failed")
    this.restartTo = undefined
    this.stop()
    this.terminalFailureCallback?.(this.terminalError)
  }

  private async handoffTerminalItems(
    items: FlowcoreDataPumpBufferItem[],
    reason: "explicit-fail" | "retry-exhausted",
  ): Promise<void> {
    const existing = items.flatMap((item) => (item.terminalTask ? [item.terminalTask] : []))
    const pending = items.filter((item) => item.status !== "terminal")
    if (!pending.length) {
      await Promise.all(existing)
      return
    }
    const generation = this.processLoopGeneration
    const controller = new AbortController()
    this.terminalControllers.add(controller)
    for (const item of pending) {
      if (item.status === "reserved") this.updateReservedStats(item, -1)
      item.status = "terminal"
    }
    // Defer invocation until every item owns its shared task. ACK/timeout re-entry
    // cannot remove an item or start a second handoff while the gate is pending.
    const task = Promise.resolve().then(async () => {
      let timer: ReturnType<typeof setTimeout> | undefined
      let abort!: () => void
      const interrupted = new Promise<never>((_resolve, reject) => {
        abort = () => reject(new Error("Durable terminal handoff aborted"))
        controller.signal.addEventListener("abort", abort, { once: true })
        timer = setTimeout(() => controller.abort(), this.options.terminalHandoff!.timeoutMs)
        if (controller.signal.aborted) abort()
      })
      try {
        await Promise.race([
          interrupted,
          Promise.resolve().then(() => {
            if (controller.signal.aborted) throw new Error("Durable terminal handoff aborted")
            return this.options.terminalHandoff!.handler(
              pending.map((item) => item.event),
              { signal: controller.signal, reason },
            )
          }),
        ])
        if (!this.isCurrentProcessLoop(generation) || controller.signal.aborted)
          throw new Error("Stale terminal handoff")
        const completed = new Set(pending)
        this.buffer = this.buffer.filter((item) => {
          if (!completed.has(item)) return true
          this.removeFromBufferStats(item)
          this.incMetricsCounter("failed", item.event.eventType, 1)
          this.failedCount++
          return false
        })
        const checkpoint = this.completeCheckpointItems(pending.map((item) => item.checkpointItem))
        await this.updateState(checkpoint)
        if (this.checkpointQueue.length <= this.options.bufferSize - this.options.bufferThreshold)
          this.waiterBufferThreshold?.()
        this.notifyBufferEmpty()
        this.updateMetricsGauges()
      } catch (error) {
        if (this.isCurrentProcessLoop(generation)) this.stopAfterTerminalError(error)
        throw error
      } finally {
        clearTimeout(timer)
        controller.signal.removeEventListener("abort", abort)
        this.terminalControllers.delete(controller)
      }
    })
    for (const item of pending) item.terminalTask = task
    await Promise.all([...existing, task])
  }

  private async completeTerminalFailures(
    items: FlowcoreDataPumpCheckpointItem[],
    callbacks: Array<() => Promise<void> | void | undefined>,
  ): Promise<void> {
    // Terminal failure is the delivery decision: these events have already left
    // the buffer and will not be retried in-process. The callbacks are
    // notifications, not a durable-delivery gate, so their failure must not
    // retain unreachable checkpoint items and permanently close the fetch window.
    const checkpoint = this.completeCheckpointItems(items)
    if (this.checkpointQueue.length <= this.options.bufferSize - this.options.bufferThreshold) {
      this.waiterBufferThreshold?.()
    }
    this.updateMetricsGauges()

    // Schedule persistence before invoking callbacks. A slow callback cannot let
    // a later checkpoint persist first and then overwrite it with this older
    // frontier when the callback eventually returns.
    const checkpointWrite = Promise.resolve(this.updateState(checkpoint))
    const results = await Promise.allSettled([
      checkpointWrite,
      ...callbacks.map((callback) => Promise.resolve().then(callback)),
    ])
    const callbackFailure = results
      .slice(1)
      .find((result): result is PromiseRejectedResult => result.status === "rejected")
    if (callbackFailure) throw callbackFailure.reason
    const checkpointFailure = results[0]
    if (checkpointFailure?.status === "rejected") throw checkpointFailure.reason
  }

  private updateReservedStats(item: FlowcoreDataPumpBufferItem, delta: 1 | -1): void {
    this.bufferReservedCount += delta
    const stat = this.bufferStats.get(item.event.eventType)
    if (stat) stat.eventReservedCount += delta
  }

  private removeFromBufferStats(item: FlowcoreDataPumpBufferItem): void {
    this.bufferSizeBytes -= item.payloadSizeBytes
    const stat = this.bufferStats.get(item.event.eventType)
    if (stat) {
      stat.eventCount--
      stat.eventSizeBytes -= item.payloadSizeBytes
    }
    if (item.status === "reserved") this.updateReservedStats(item, -1)
  }

  private resetBufferStats(): void {
    this.bufferReservedCount = 0
    this.bufferSizeBytes = 0
    for (const stat of this.bufferStats.values()) {
      stat.eventCount = 0
      stat.eventReservedCount = 0
      stat.eventSizeBytes = 0
    }
  }

  private updateMetricsGauges(synchronous = false): void {
    if (synchronous) {
      this.gaugePublicationScheduled = false
      this.publishMetricsGauges()
      return
    }
    if (this.gaugePublicationScheduled) return
    this.gaugePublicationScheduled = true
    queueMicrotask(() => {
      if (!this.gaugePublicationScheduled) return
      this.gaugePublicationScheduled = false
      this.publishMetricsGauges()
    })
  }

  private publishMetricsGauges(): void {
    metrics.checkpointQueueDepthGauge.set(
      {
        tenant: this.dataSource.tenant,
        data_core: this.dataSource.dataCore,
        flow_type: this.dataSource.flowType,
      },
      this.checkpointQueue.length,
    )
    for (const [eventType, stat] of this.bufferStats) {
      const labels = {
        tenant: this.dataSource.tenant,
        data_core: this.dataSource.dataCore,
        flow_type: this.dataSource.flowType,
        event_type: eventType,
      }
      metrics.bufferEventCountGauge.set(labels, stat.eventCount)
      metrics.bufferReservedEventCountGauge.set(labels, stat.eventReservedCount)
      metrics.bufferSizeBytesGauge.set(labels, stat.eventSizeBytes)
    }
  }

  private incMetricsCounter(name: "acknowledged" | "failed" | "pulled", eventType: string, value: number) {
    switch (name) {
      case "acknowledged":
        metrics.eventsAcknowledgedCounter.inc(
          {
            tenant: this.dataSource.tenant,
            data_core: this.dataSource.dataCore,
            flow_type: this.dataSource.flowType,
            event_type: eventType,
          },
          value,
        )
        break
      case "failed":
        metrics.eventsFailedCounter.inc(
          {
            tenant: this.dataSource.tenant,
            data_core: this.dataSource.dataCore,
            flow_type: this.dataSource.flowType,
            event_type: eventType,
          },
          value,
        )
        break
      case "pulled":
        metrics.eventsPulledSizeBytesCounter.inc(
          {
            tenant: this.dataSource.tenant,
            data_core: this.dataSource.dataCore,
            flow_type: this.dataSource.flowType,
            event_type: eventType,
          },
          value,
        )
        break
    }
  }

  // #endregion

  // #region Waiters

  private publicEventWaiter?: () => void
  private readonly processEventWaiters = new Map<number, () => void>()

  private notifyEventWaiters(includePublic = true): void {
    if (includePublic) {
      const publicWaiter = this.publicEventWaiter
      this.publicEventWaiter = undefined
      publicWaiter?.()
    }
    const processWaiters = [...this.processEventWaiters.values()]
    this.processEventWaiters.clear()
    for (const waiter of processWaiters) waiter()
  }

  private async waitForEvents(generation?: number) {
    const promise = new Promise<void>((resolve) => {
      if (generation === undefined) {
        this.publicEventWaiter = resolve
      } else {
        this.processEventWaiters.set(generation, resolve)
      }
    })
    await this.replayObserver.observeIdle("waiting_for_events", () => promise)
  }

  private waiterBufferThreshold?: () => void
  private async waitForBufferThreshold() {
    const promise = new Promise<void>((resolve) => {
      this.waiterBufferThreshold = resolve
    })
    await promise
  }

  private waiterBufferEmpty?: () => void
  private notifyBufferEmpty(): void {
    if (!this.buffer.length) {
      this.waiterBufferEmpty?.()
    }
  }

  private async waitForBufferEmpty() {
    if (!this.buffer.length) {
      return
    }
    const promise = new Promise<void>((resolve) => {
      this.waiterBufferEmpty = resolve
    })
    await promise
  }

  // #endregion
}
