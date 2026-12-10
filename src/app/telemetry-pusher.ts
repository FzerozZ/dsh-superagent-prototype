/** Event-driven HTTP pusher (with optional idle heartbeat) that forwards telemetry snapshots and incremental events to an external Cloudflare Worker console. */
import type { Machine } from '../deployment.ts'
import { KV } from '../kv.ts'
import type { Store } from './store.ts'
import { telemetryPush } from './views/telemetry.ts'

export interface TelemetryWatermarks {
  last_call_id: number
  last_compaction_id: number
  last_stage_id: number
}

export interface TelemetryPushStatus {
  enabled: boolean
  url: string
  instance_id: string
  interval_ms: number
  last_pushed_at: string | null
  last_error: string | null
  consecutive_failures: number
  watermarks: TelemetryWatermarks
}

export interface TelemetryPushResult {
  pushed: boolean
  batches: number
  status: TelemetryPushStatus
}

export interface TelemetryPusherHost {
  readonly store: Store
  readonly machine: Pick<
    Machine,
    'telemetryPushEnabled' | 'telemetryPushUrl' | 'telemetryPushToken' | 'telemetryPushIntervalMs' | 'telemetryPushInstanceId'
  >
  readonly masterId: string
  readonly lifetime: AbortSignal
  repository(): string | undefined
  load(): { running: number; queued: number; maxWorkers: number; paused: boolean }
  log?(message: string): void
  /** Coalescing delay in ms before pushing after a change event (defaults to 500ms). */
  debounceMs?: number
}

const BATCH_LIMIT = 200
const MAX_BATCHES_PER_TICK = 5
const REQUEST_TIMEOUT_MS = 15_000
const MIN_HEARTBEAT_MS = 5_000
const DEFAULT_DEBOUNCE_MS = 500
const RETRY_BASE_MS = 5_000
const RETRY_MAX_MS = 60_000
const DEFAULT_WATERMARKS: TelemetryWatermarks = { last_call_id: 0, last_compaction_id: 0, last_stage_id: 0 }

/**
 * Pushes global totals, team pipeline rollups, per-ticket snapshots, and watermark-tracked incremental
 * `token_calls`, `token_compactions`, and `stage_events` to a configured HTTP(S) endpoint (such as a Cloudflare Worker)
 * whenever any change occurs (`notify()`), with optional idle heartbeat when `telemetryPushIntervalMs > 0`.
 * Reads volatile plugin configuration on every push so operators can toggle pushing on/off or update URL/interval without a restart.
 */
export class TelemetryPusher {
  private heartbeatTimer?: ReturnType<typeof setTimeout>
  private changeTimer?: ReturnType<typeof setTimeout>
  private stopped = false
  private inFlight?: Promise<TelemetryPushResult>
  private pendingChange = false
  private lastPushedAt: string | null = null
  private lastError: string | null = null
  private consecutiveFailures = 0

  constructor(private readonly host: TelemetryPusherHost) {}

  /** Starts the pusher and optional idle heartbeat loop; safe to call once after Runtime setup completes. */
  start(): void {
    this.stopped = false
    this.scheduleHeartbeat()
  }

  /** Stops timers and waits for any in-flight HTTP push to settle. */
  async stop(): Promise<void> {
    this.stopped = true
    this.pendingChange = false
    if (this.heartbeatTimer) { clearTimeout(this.heartbeatTimer); this.heartbeatTimer = undefined }
    if (this.changeTimer) { clearTimeout(this.changeTimer); this.changeTimer = undefined }
    await this.inFlight?.catch(() => {})
  }

  /** Schedules an immediate (debounced) push whenever domain or telemetry state changes. */
  notify(): void {
    if (this.stopped || this.host.lifetime.aborted) return
    const { enabled, url } = this.readConfig()
    if (!enabled || !url) return
    if (this.inFlight) {
      this.pendingChange = true
      return
    }
    if (this.changeTimer) return
    const delay = Math.max(0, this.host.debounceMs ?? DEFAULT_DEBOUNCE_MS)
    this.changeTimer = setTimeout(() => {
      this.changeTimer = undefined
      void this.pushNow()
    }, delay)
    this.changeTimer.unref?.()
  }

  /** Returns current push configuration, runtime health, and persisted SQLite watermarks. */
  status(): TelemetryPushStatus {
    const config = this.readConfig()
    return {
      enabled: config.enabled,
      url: config.url,
      instance_id: config.instanceId,
      interval_ms: config.intervalMs,
      last_pushed_at: this.lastPushedAt,
      last_error: this.lastError,
      consecutive_failures: this.consecutiveFailures,
      watermarks: this.watermarks(),
    }
  }

  /** Runs a push cycle immediately, serializing concurrent callers and automatically flushing changes that arrive mid-flight. */
  pushNow(): Promise<TelemetryPushResult> {
    if (this.changeTimer) { clearTimeout(this.changeTimer); this.changeTimer = undefined }
    if (this.inFlight) {
      this.pendingChange = true
      return this.inFlight
    }
    const run = this.executeCycle().finally(() => {
      if (this.inFlight === run) this.inFlight = undefined
      if (this.pendingChange && !this.stopped && !this.host.lifetime.aborted) {
        this.pendingChange = false
        this.notify()
      }
    })
    this.inFlight = run
    return run
  }

  private readConfig() {
    const { machine, masterId } = this.host
    const enabled = Boolean(machine.telemetryPushEnabled.get())
    const url = machine.telemetryPushUrl.get().trim()
    const token = machine.telemetryPushToken.get().trim() || (process.env.DSH_SUPERAGENT_TELEMETRY_TOKEN ?? '').trim()
    const rawInterval = machine.telemetryPushIntervalMs.get()
    const intervalMs = rawInterval === 0 ? 0
      : Number.isFinite(rawInterval) && rawInterval >= MIN_HEARTBEAT_MS ? Math.round(rawInterval) : 30_000
    const instanceId = machine.telemetryPushInstanceId.get().trim() || masterId
    return { enabled, url, token, intervalMs, instanceId }
  }

  private watermarks(): TelemetryWatermarks {
    return this.host.store.get(KV.telemetry.watermarks) ?? { ...DEFAULT_WATERMARKS }
  }

  private scheduleHeartbeat(): void {
    if (this.stopped || this.host.lifetime.aborted) return
    if (this.heartbeatTimer) { clearTimeout(this.heartbeatTimer); this.heartbeatTimer = undefined }
    const { intervalMs } = this.readConfig()
    // Re-check periodically even when intervalMs === 0 so live-enabling a heartbeat via volatile config takes effect.
    const waitMs = intervalMs > 0 ? intervalMs : 30_000
    this.heartbeatTimer = setTimeout(() => {
      this.heartbeatTimer = undefined
      const current = this.readConfig()
      if (current.enabled && current.url && current.intervalMs > 0) {
        void this.pushNow().finally(() => { this.scheduleHeartbeat() })
      } else {
        this.scheduleHeartbeat()
      }
    }, waitMs)
    this.heartbeatTimer.unref?.()
  }

  private scheduleRetry(): void {
    if (this.stopped || this.host.lifetime.aborted || this.changeTimer) return
    const delay = Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** Math.min(this.consecutiveFailures - 1, 4))
    this.changeTimer = setTimeout(() => {
      this.changeTimer = undefined
      void this.pushNow()
    }, delay)
    this.changeTimer.unref?.()
  }

  private async executeCycle(): Promise<TelemetryPushResult> {
    const config = this.readConfig()
    if (!config.enabled || !config.url || this.stopped || this.host.lifetime.aborted) {
      return { pushed: false, batches: 0, status: this.status() }
    }
    let batches = 0
    try {
      for (let i = 0; i < MAX_BATCHES_PER_TICK; i++) {
        if (this.stopped || this.host.lifetime.aborted) break
        const current = this.watermarks()
        const base = telemetryPush(this.host.store, this.host.repository(), {
          afterCallId: current.last_call_id,
          afterCompactionId: current.last_compaction_id,
          afterStageId: current.last_stage_id,
          limit: BATCH_LIMIT,
        })
        const load = this.host.load()
        const payload = {
          ...base,
          instance_id: config.instanceId,
          heartbeat: {
            ...base.heartbeat,
            at: base.generated_at,
            status: load.paused ? 'paused' : 'online',
            repository: base.repository,
            running_workers: load.running,
            queued_workers: load.queued,
            max_workers: load.maxWorkers,
          },
        }
        const headers: Record<string, string> = { 'content-type': 'application/json' }
        if (config.token) headers.authorization = `Bearer ${config.token}`
        const signal = AbortSignal.any([this.host.lifetime, AbortSignal.timeout(REQUEST_TIMEOUT_MS)])
        const response = await fetch(config.url, { method: 'POST', headers, body: JSON.stringify(payload), signal })
        if (!response.ok) {
          const detail = (await response.text().catch(() => '')).slice(0, 300)
          throw new Error(`HTTP ${response.status}${detail ? `: ${detail}` : ''}`)
        }
        this.host.store.set(KV.telemetry.watermarks, base.watermarks)
        this.lastPushedAt = new Date().toISOString()
        this.lastError = null
        this.consecutiveFailures = 0
        batches++
        const hasMore = base.token_calls.length >= BATCH_LIMIT
          || base.token_compactions.length >= BATCH_LIMIT
          || base.stage_events.length >= BATCH_LIMIT
        if (!hasMore) break
      }
      return { pushed: batches > 0, batches, status: this.status() }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      this.lastError = message
      this.consecutiveFailures++
      this.host.log?.(`dsh-superagent telemetry push failed (${this.consecutiveFailures}): ${message}`)
      this.scheduleRetry()
      return { pushed: false, batches, status: this.status() }
    }
  }
}
