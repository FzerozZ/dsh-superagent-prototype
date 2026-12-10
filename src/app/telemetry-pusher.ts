/** Configurable periodic HTTP pusher that forwards telemetry snapshots and incremental events to an external Cloudflare Worker console. */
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
}

const BATCH_LIMIT = 200
const MAX_BATCHES_PER_TICK = 5
const REQUEST_TIMEOUT_MS = 15_000
const MIN_INTERVAL_MS = 5_000
const DEFAULT_WATERMARKS: TelemetryWatermarks = { last_call_id: 0, last_compaction_id: 0, last_stage_id: 0 }

/**
 * Periodically pushes global totals, team pipeline rollups, per-ticket snapshots, and watermark-tracked incremental
 * `token_calls`, `token_compactions`, and `stage_events` to a configured HTTP(S) endpoint (such as a Cloudflare Worker).
 * Reads volatile plugin configuration on every tick so operators can toggle pushing on/off or update URL/interval without a restart.
 */
export class TelemetryPusher {
  private timer?: ReturnType<typeof setTimeout>
  private stopped = false
  private inFlight?: Promise<TelemetryPushResult>
  private lastPushedAt: string | null = null
  private lastError: string | null = null
  private consecutiveFailures = 0

  constructor(private readonly host: TelemetryPusherHost) {}

  /** Starts the background push loop; safe to call once after Runtime setup completes. */
  start(): void {
    this.stopped = false
    this.schedule()
  }

  /** Stops future ticks and waits for any in-flight HTTP push to settle. */
  async stop(): Promise<void> {
    this.stopped = true
    if (this.timer) { clearTimeout(this.timer); this.timer = undefined }
    await this.inFlight?.catch(() => {})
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

  /** Runs a single push cycle immediately, serializing concurrent callers so watermarks never race. */
  pushNow(): Promise<TelemetryPushResult> {
    if (this.inFlight) return this.inFlight
    const run = this.executeCycle().finally(() => {
      if (this.inFlight === run) this.inFlight = undefined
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
    const intervalMs = Number.isFinite(rawInterval) && rawInterval >= MIN_INTERVAL_MS ? Math.round(rawInterval) : 30_000
    const instanceId = machine.telemetryPushInstanceId.get().trim() || masterId
    return { enabled, url, token, intervalMs, instanceId }
  }

  private watermarks(): TelemetryWatermarks {
    return this.host.store.get(KV.telemetry.watermarks) ?? { ...DEFAULT_WATERMARKS }
  }

  private schedule(): void {
    if (this.stopped || this.host.lifetime.aborted) return
    if (this.timer) clearTimeout(this.timer)
    const { intervalMs } = this.readConfig()
    this.timer = setTimeout(() => {
      this.timer = undefined
      void this.pushNow().finally(() => { this.schedule() })
    }, intervalMs)
    this.timer.unref?.()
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
      return { pushed: false, batches, status: this.status() }
    }
  }
}
