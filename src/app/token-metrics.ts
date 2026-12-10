/** Read-only telemetry collector for LLM token usage, context pressure, compaction, tool latency, and per-stage analysis/outcomes. */
import type { Context } from '@deepseek-ai/cordis'
import type { Session, SessionId } from '@deepseek-ai/dsh-session'
import { reasonText, type DomainEvent, type ReportState, type Ticket } from '../core/index.ts'
import { ticketOfSession } from '../executor/dsh.ts'
import type { Store } from './store.ts'

export type TelemetryRole = 'orchestrator' | 'worker' | 'subagent'
export type TelemetryStage = 'assessment' | 'superagent' | 'compaction'

export interface TokenMetricsHost {
  readonly context: Context
  readonly store: Pick<Store, 'db' | 'tickets' | 'triggers' | 'threads' | 'decisions'>
  readonly masterId: string
  readonly report?: (error: unknown) => void
  /** Called whenever a new telemetry row is persisted so event-driven pushers can flush promptly. */
  readonly onChange?: () => void
}

interface SessionProjectionService {
  stateOf?(session: Session, key: string): unknown
}

interface PendingCompaction {
  startedAt: number
  beforeTokens: number | null
  kind?: 'summary' | 'prune'
  shadowedTokens?: number | null
  summaryInputTokens?: number | null
  summaryOutputTokens?: number | null
  summaryCacheReadTokens?: number | null
  afterTokens?: number | null
}

interface PendingTool {
  at: number
  turn: number
  step: number
  name: string
  args: Record<string, unknown> | undefined
  callRowId: number | undefined
}

interface ActiveEvalTiming {
  startedAt: string
  deliveredAt?: string
  threadKey: string
  triggerIds: string[]
  reads: string[]
}

const PREVIEW_MAX = 1000
const SUMMARY_MAX = 2000
const MAX_PENDING_KEYS = 500

const asRecord = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined
const asInt = (value: unknown): number | null =>
  typeof value === 'number' && Number.isFinite(value) && value >= 0 ? Math.round(value) : null
const asString = (value: unknown): string | null => typeof value === 'string' && value.length > 0 ? value : null
const truncate = (text: string, max = PREVIEW_MAX): string => text.length <= max ? text : `${text.slice(0, max)}…`
const isoAt = (time: unknown): string => {
  const ms = typeof time === 'number' && Number.isFinite(time) && time >= 0 && time <= 8.64e15 ? time : Date.now()
  return new Date(ms).toISOString()
}
const msAt = (time: unknown): number =>
  typeof time === 'number' && Number.isFinite(time) && time >= 0 && time <= 8.64e15 ? time : Date.now()

function parseJsonObject(raw: unknown): Record<string, unknown> | undefined {
  if (typeof raw !== 'string' || !raw.trim()) return undefined
  try { return asRecord(JSON.parse(raw)) } catch { return undefined }
}

function trimMap<K, V>(map: Map<K, V>, max = MAX_PENDING_KEYS): void {
  if (map.size <= max) return
  const drop = map.size - max
  let removed = 0
  for (const key of map.keys()) {
    map.delete(key)
    if (++removed >= drop) break
  }
}

/** Extracts a GitHub issue/PR number from a ticket's followed threads, channels, or origin trigger. */
export function ticketIssueNumber(store: Pick<Store, 'triggers'>, ticket: Ticket | undefined): number | null {
  if (!ticket) return null
  const fromKey = (threadKey: string): number | null => {
    if (!threadKey.startsWith('github:')) return null
    const raw = threadKey.slice('github:'.length)
    return /^\d+$/.test(raw) ? Number(raw) : null
  }
  const own = ticket.follows?.find(item => item.own && fromKey(item.thread) !== null)
  if (own) return fromKey(own.thread)
  for (const follow of ticket.follows ?? []) {
    const num = fromKey(follow.thread)
    if (num !== null) return num
  }
  for (const channel of ticket.channels) {
    if (channel.source !== 'github') continue
    const num = fromKey(channel.thread) ?? (channel.address.number && /^\d+$/.test(channel.address.number) ? Number(channel.address.number) : null)
    if (num !== null) return num
  }
  const origin = store.triggers.get(ticket.origin.triggerId)
  for (const ref of origin?.threads ?? []) {
    if (ref.source === 'github' && /^\d+$/.test(ref.id)) return Number(ref.id)
  }
  return null
}

function formatToolSummary(name: string, args: Record<string, unknown> | undefined): string {
  if (!args) return name
  if (name === 'orchestrator_eval_read') {
    const resource = asString(args.resource) ?? 'unknown'
    const target = asString(args.path) ?? asString(args.message_id) ?? asString(args.image_id) ?? asString(args.cursor)
    return target ? `${name}(${resource}:${truncate(target, 80)})` : `${name}(${resource})`
  }
  if (name === 'read' || name === 'edit' || name === 'write') {
    const path = asString(args.path) ?? asString(args.file_path)
    return path ? `${name}(${truncate(path, 80)})` : name
  }
  if (name === 'bash' || name === 'pwsh') {
    const cmd = asString(args.command)
    return cmd ? `${name}(${truncate(cmd.replace(/\s+/g, ' ').trim(), 60)})` : name
  }
  if (name === 'subagent') {
    const task = asString(args.description) ?? asString(args.role) ?? asString(args.prompt) ?? asString(args.task)
    return task ? `${name}(${truncate(task.replace(/\s+/g, ' ').trim(), 60)})` : name
  }
  return name
}

function extractResultText(message: Record<string, unknown> | undefined): string {
  const content = message?.content
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const parts: string[] = []
  for (const block of content) {
    const item = asRecord(block)
    if (item?.type === 'text' && typeof item.text === 'string') parts.push(item.text)
  }
  return parts.join('\n').trim()
}

/**
 * Observes DSH `session/event` streams and dsh-superagent lifecycle events to persist per-step token usage,
 * context pressure, compaction ratios, tool latencies, and stage analysis/outcomes into SQLite (`token_call`,
 * `token_compaction`, `stage_event`). All observer failures are caught and reported so collection never disrupts execution.
 */
export class TokenMetrics {
  private readonly disposers: (() => void)[] = []
  private readonly stepStarts = new Map<string, number>()
  private readonly stepCallRows = new Map<string, number>()
  private readonly toolStarts = new Map<string, PendingTool>()
  private readonly compactions = new Map<string, PendingCompaction>()
  private readonly lastContextTokens = new Map<string, number>()
  private readonly subagentTickets = new Map<string, string>()
  private readonly evalTimings = new Map<string, ActiveEvalTiming>()
  private readonly pendingEvalRows = new Map<string, number[]>()
  private readonly pendingTriggerRows = new Map<string, number[]>()

  constructor(private readonly host: TokenMetricsHost) {}

  /** Subscribes to DSH `session/event` streams; call once during Runtime startup. */
  install(): void {
    this.disposers.push(this.host.context.on('session/event', (session, event) => {
      this.safe(() => this.observeSessionEvent(session, event as unknown as { type: string; time: number; data: unknown }))
    }))
  }

  /** Releases event subscriptions and clears in-memory tracking maps. */
  dispose(): void {
    for (const dispose of this.disposers.splice(0)) dispose()
    this.stepStarts.clear()
    this.stepCallRows.clear()
    this.toolStarts.clear()
    this.compactions.clear()
    this.lastContextTokens.clear()
    this.subagentTickets.clear()
    this.evalTimings.clear()
    this.pendingEvalRows.clear()
    this.pendingTriggerRows.clear()
  }

  /** Records when an Eval candidate card reached the main Session, separating queue wait from active assessment. */
  observeCandidateDelivered(evalId: string, at = new Date().toISOString()): void {
    this.safe(() => {
      const timing = this.evalTimings.get(evalId)
      if (timing && !timing.deliveredAt) timing.deliveredAt = at
    })
  }

  /** Records workspace prepare command wall-clock duration and outcome for a Ticket. */
  observePrepare(ticketId: string, startedAtMs: number, endedAtMs: number, error?: unknown): void {
    this.safe(() => {
      const ticket = this.host.store.tickets.get(ticketId)
      const issueNumber = ticketIssueNumber(this.host.store, ticket)
      const startedAt = new Date(startedAtMs).toISOString()
      const endedAt = new Date(endedAtMs).toISOString()
      const durationMs = Math.max(0, Math.round(endedAtMs - startedAtMs))
      const failed = error !== undefined
      const summary = failed ? truncate(error instanceof Error ? error.message : String(error), SUMMARY_MAX) : 'Workspace prepared'
      this.insertStageEvent({
        at: endedAt,
        stage: 'prepare',
        ticketId,
        issueNumber,
        evalId: null,
        decisionId: null,
        sessionId: `worker-${ticketId}`,
        startedAt,
        endedAt,
        durationMs,
        outcome: failed ? 'failed' : 'ok',
        summary,
        detail: failed ? { error: summary } : null,
      })
    })
  }

  /** Records every worker report (`progress`, `waiting`, `ready`, `blocked`, `failed`, `dropped`) without overwriting prior reports. */
  observeReport(ticketId: string, report: { state: ReportState; summary: string; question?: string | null; askedBy?: string; answers?: string }): void {
    this.safe(() => {
      const ticket = this.host.store.tickets.get(ticketId)
      const issueNumber = ticketIssueNumber(this.host.store, ticket)
      const at = new Date().toISOString()
      this.insertStageEvent({
        at,
        stage: 'report',
        ticketId,
        issueNumber,
        evalId: null,
        decisionId: null,
        sessionId: `worker-${ticketId}`,
        startedAt: null,
        endedAt: at,
        durationMs: null,
        outcome: report.state,
        summary: truncate(report.summary, SUMMARY_MAX),
        detail: {
          state: report.state,
          ...(report.question ? { question: truncate(report.question, PREVIEW_MAX) } : {}),
          ...(report.askedBy ? { asked_by: report.askedBy } : {}),
          ...(report.answers ? { answers: report.answers } : {}),
        },
      })
    })
  }

  /** Observes Engine domain events to record Eval spans, backfill orchestrator calls, and capture final Ticket outcomes. */
  observeDomain(event: DomainEvent): void {
    this.safe(() => {
      if (event.type === 'eval.started') {
        const { evalId, threadKey, triggerIds } = event.data
        const thread = this.host.store.threads.get(threadKey)
        this.evalTimings.set(evalId, {
          startedAt: thread?.evaluating?.startedAt ?? new Date().toISOString(),
          threadKey,
          triggerIds: [...triggerIds],
          reads: [],
        })
        trimMap(this.evalTimings)
        return
      }
      if (event.type === 'decision.recorded') {
        const decision = this.host.store.decisions.get(event.data.decisionId)
        if (!decision) return
        const timing = this.evalTimings.get(decision.evalId)
        this.evalTimings.delete(decision.evalId)
        const ticket = decision.ticketId ? this.host.store.tickets.get(decision.ticketId) : undefined
        const issueNumber = ticketIssueNumber(this.host.store, ticket) ?? this.issueFromThreadKey(decision.threadKey)
        const startedAt = timing?.startedAt ?? this.earliestTriggerAt(decision.triggerIds) ?? decision.at
        const durationMs = this.diffMs(startedAt, decision.at)
        const queueWaitMs = timing?.deliveredAt ? this.diffMs(startedAt, timing.deliveredAt) : null
        const activeEvalMs = timing?.deliveredAt ? this.diffMs(timing.deliveredAt, decision.at) : null
        const audit = asRecord(decision.audit)
        const outcome = decision.kind === 'ignore' && audit?.would_accept === true ? 'wouldAccept' : decision.kind
        const summary = truncate(reasonText(decision.reason), SUMMARY_MAX)
        this.insertStageEvent({
          at: decision.at,
          stage: 'eval',
          ticketId: decision.ticketId ?? null,
          issueNumber,
          evalId: decision.evalId,
          decisionId: decision.id,
          sessionId: this.host.masterId,
          startedAt,
          endedAt: decision.at,
          durationMs,
          outcome,
          summary,
          detail: {
            kind: decision.kind,
            strength: decision.strength,
            thread: decision.threadKey,
            trigger_ids: decision.triggerIds,
            ...(queueWaitMs !== null ? { queue_wait_ms: queueWaitMs } : {}),
            ...(activeEvalMs !== null ? { active_eval_ms: activeEvalMs } : {}),
            ...(audit?.rule_assessments ? { rule_assessments: audit.rule_assessments } : {}),
            ...(audit?.direction ? { direction: audit.direction } : {}),
            ...(timing?.reads.length ? { reads: timing.reads } : {}),
          },
        })
        this.backfillOrchestratorCalls(decision.evalId, decision.id, decision.ticketId ?? null, issueNumber, decision.triggerIds)
        return
      }
      if (event.type === 'ticket.ended') {
        const ticket = this.host.store.tickets.get(event.data.ticketId)
        if (!ticket?.ended) return
        const issueNumber = ticketIssueNumber(this.host.store, ticket)
        const durationMs = this.diffMs(ticket.createdAt, ticket.ended.at)
        const readyAt = ticket.assignments.findLast(item => item.report?.state === 'ready')?.report?.at
        const reviewWaitMs = readyAt ? this.diffMs(readyAt, ticket.ended.at) : null
        this.insertStageEvent({
          at: ticket.ended.at,
          stage: 'ticket_end',
          ticketId: ticket.id,
          issueNumber,
          evalId: null,
          decisionId: ticket.decisionId || null,
          sessionId: `worker-${ticket.id}`,
          startedAt: ticket.createdAt,
          endedAt: ticket.ended.at,
          durationMs,
          outcome: ticket.ended.outcome,
          summary: truncate(ticket.ended.reason ?? ticket.ended.outcome, SUMMARY_MAX),
          detail: {
            by: ticket.ended.by,
            outcome: ticket.ended.outcome,
            assignments: ticket.assignments.length,
            ...(reviewWaitMs !== null ? { review_wait_ms: reviewWaitMs } : {}),
          },
        })
      }
    })
  }

  private safe(run: () => void): void {
    try { run() } catch (error) { this.host.report?.(error) }
  }

  private diffMs(fromIso: string, toIso: string): number | null {
    const from = Date.parse(fromIso), to = Date.parse(toIso)
    return Number.isFinite(from) && Number.isFinite(to) ? Math.max(0, Math.round(to - from)) : null
  }

  private earliestTriggerAt(triggerIds: readonly string[]): string | undefined {
    let earliest: string | undefined
    for (const id of triggerIds) {
      const at = this.host.store.triggers.get(id)?.at
      if (at && (!earliest || at < earliest)) earliest = at
    }
    return earliest
  }

  private issueFromThreadKey(threadKey: string): number | null {
    if (!threadKey.startsWith('github:')) return null
    const raw = threadKey.slice('github:'.length)
    return /^\d+$/.test(raw) ? Number(raw) : null
  }

  private classifySession(session: Session): { role: TelemetryRole; ticketId: string | null } | undefined {
    const id = String(session.id)
    if (id === this.host.masterId) return { role: 'orchestrator', ticketId: null }
    const direct = ticketOfSession(id)
    if (direct !== undefined) return { role: 'worker', ticketId: direct }
    const cached = this.subagentTickets.get(id)
    if (cached !== undefined) return { role: 'subagent', ticketId: cached }
    let parent = session.header?.parentSession as string | undefined
    for (let depth = 0; parent !== undefined && depth < 8; depth++) {
      const parentTicket = ticketOfSession(parent) ?? this.subagentTickets.get(parent)
      if (parentTicket !== undefined) {
        this.subagentTickets.set(id, parentTicket)
        trimMap(this.subagentTickets)
        return { role: 'subagent', ticketId: parentTicket }
      }
      const nextAgent = this.host.context.agents?.get(parent as SessionId)
      const nextSession = nextAgent?.session ?? this.host.context.sessions?.get(parent as SessionId)
      parent = nextSession?.header?.parentSession as string | undefined
    }
    return undefined
  }

  private readProjection(session: Session, key: string): Record<string, unknown> | undefined {
    try {
      const service = this.host.context.get('sessionProjections') as SessionProjectionService | undefined
      return asRecord(service?.stateOf?.(session, key))
    } catch { return undefined }
  }

  private readRouteInfo(session: Session, messageSource?: Record<string, unknown>): {
    provider: string | null; model: string | null; contextWindow: number | null
  } {
    let reqCtx: { provider?: string; model?: string; contextWindow?: number } | undefined
    let reqHeader: { config?: { provider?: string; model?: string } } | undefined
    try { reqCtx = session.requestContext?.() } catch { /* ignore */ }
    try { reqHeader = session.requestHeader?.() } catch { /* ignore */ }
    const provider = asString(messageSource?.provider) ?? asString(reqCtx?.provider) ?? asString(reqHeader?.config?.provider)
    const model = asString(messageSource?.model) ?? asString(reqCtx?.model) ?? asString(reqHeader?.config?.model)
    const contextWindow = asInt(reqCtx?.contextWindow)
    return { provider, model, contextWindow }
  }

  private observeSessionEvent(session: Session, event: { type: string; time: number; data: unknown }): void {
    const who = this.classifySession(session)
    if (!who) return
    const data = asRecord(event.data)
    if (!data) return
    const sessionId = String(session.id)
    const eventTime = msAt(event.time)

    if (event.type === 'step/start') {
      const turn = asInt(data.turn), step = asInt(data.step)
      if (turn !== null && step !== null) {
        this.stepStarts.set(`${sessionId}:${turn}:${step}`, eventTime)
        trimMap(this.stepStarts)
      }
      return
    }

    if (event.type === 'assistant/message' || event.type === 'assistant/attempt') {
      this.recordAssistantEvent(session, who, event.type === 'assistant/attempt', eventTime, data)
      return
    }

    if (event.type === 'tool/call') {
      const callId = asString(data.callId), name = asString(data.name)
      const turn = asInt(data.turn) ?? 0, step = asInt(data.step) ?? 0
      if (!callId || !name) return
      const args = parseJsonObject(data.arguments)
      const stepKey = `${sessionId}:${turn}:${step}`
      const callRowId = this.stepCallRows.get(stepKey)
      this.toolStarts.set(`${sessionId}:${callId}`, { at: eventTime, turn, step, name, args, callRowId })
      trimMap(this.toolStarts)
      if (who.role === 'orchestrator' && args) this.observeOrchestratorToolCall(name, args, callRowId)
      return
    }

    if (event.type === 'tool/result') {
      const message = asRecord(data.message)
      const callId = asString(message?.toolCallId) ?? asString(data.callId)
      if (!callId) return
      const pending = this.toolStarts.get(`${sessionId}:${callId}`)
      if (!pending) return
      this.toolStarts.delete(`${sessionId}:${callId}`)
      const elapsed = Math.max(0, Math.round(eventTime - pending.at))
      const rowId = pending.callRowId ?? this.stepCallRows.get(`${sessionId}:${pending.turn}:${pending.step}`)
      if (rowId !== undefined) {
        this.host.store.db.prepare('UPDATE token_call SET tool_ms = tool_ms + ?, tool_calls = tool_calls + 1 WHERE id = ?').run(elapsed, rowId)
      }
      if (pending.name === 'subagent' && who.ticketId) {
        const isError = message?.isError === true || data.error !== undefined
        const task = asString(pending.args?.prompt) ?? asString(pending.args?.task) ?? asString(pending.args?.description) ?? ''
        const resultText = extractResultText(message)
        const ticket = this.host.store.tickets.get(who.ticketId)
        this.insertStageEvent({
          at: isoAt(eventTime),
          stage: 'subagent',
          ticketId: who.ticketId,
          issueNumber: ticketIssueNumber(this.host.store, ticket),
          evalId: null,
          decisionId: null,
          sessionId,
          startedAt: isoAt(pending.at),
          endedAt: isoAt(eventTime),
          durationMs: elapsed,
          outcome: isError ? 'error' : 'completed',
          summary: truncate(task || resultText || 'subagent', SUMMARY_MAX),
          detail: {
            call_id: callId,
            ...(task ? { task: truncate(task, SUMMARY_MAX) } : {}),
            ...(resultText ? { result_preview: truncate(resultText, SUMMARY_MAX) } : {}),
            is_error: isError,
          },
        })
      }
      return
    }

    if (event.type === 'compaction/start' || event.type === 'compaction/summary'
      || event.type === 'compaction/prune' || event.type === 'compaction/end') {
      this.observeCompactionEvent(session, who, event.type, eventTime, data)
    }
  }

  private recordAssistantEvent(
    session: Session,
    who: { role: TelemetryRole; ticketId: string | null },
    attemptFailed: boolean,
    eventTime: number,
    data: Record<string, unknown>,
  ): void {
    const sessionId = String(session.id)
    const turn = asInt(data.turn), step = asInt(data.step)
    const stepKey = turn !== null && step !== null ? `${sessionId}:${turn}:${step}` : undefined
    const startedAt = stepKey ? this.stepStarts.get(stepKey) : undefined
    const durationMs = startedAt !== undefined ? Math.max(0, Math.round(eventTime - startedAt)) : null

    const usage = asRecord(data.usage)
    const inputTokens = asInt(usage?.inputTokens)
    const outputTokens = asInt(usage?.outputTokens)
    const cacheReadTokens = asInt(usage?.cacheReadTokens)
    const cacheWriteTokens = asInt(usage?.cacheWriteTokens)
    const reasoningTokens = asInt(usage?.reasoningTokens)
    const hasUsage = inputTokens !== null && outputTokens !== null
    const totalTokens = asInt(usage?.totalTokens) ?? (hasUsage
      ? inputTokens + outputTokens + (cacheReadTokens ?? 0) + (cacheWriteTokens ?? 0)
      : null)

    const pressure = this.readProjection(session, 'contextPressure')
    const breakdown = this.readProjection(session, 'contextBreakdown')
    const message = asRecord(data.message)
    const route = this.readRouteInfo(session, asRecord(message?.source))

    // Compute exact prompt context from this step's usage first to avoid projection subscriber ordering races.
    const contextTokens = hasUsage
      ? inputTokens + (cacheReadTokens ?? 0) + (cacheWriteTokens ?? 0)
      : asInt(pressure?.pressureTokens)
    if (contextTokens !== null) this.lastContextTokens.set(sessionId, contextTokens)
    const contextWindow = asInt(pressure?.contextWindow) ?? route.contextWindow
    const contextRatio = contextTokens !== null && contextWindow !== null && contextWindow > 0
      ? Number((contextTokens / contextWindow).toFixed(4))
      : null
    const projectedTokens = asInt(pressure?.projectedTokens)

    const content = Array.isArray(message?.content) ? message.content : []
    const thinkingParts: string[] = []
    const textParts: string[] = []
    const toolsUsed: string[] = []
    const extractedTriggers: string[] = []
    let extractedTicketId: string | null = null

    for (const rawBlock of content) {
      const block = asRecord(rawBlock)
      if (!block) continue
      if (block.type === 'reasoning' && typeof block.text === 'string' && block.text.trim()) {
        thinkingParts.push(block.text.trim())
      } else if (block.type === 'text' && typeof block.text === 'string' && block.text.trim()) {
        textParts.push(block.text.trim())
      } else if (block.type === 'tool-call' && typeof block.name === 'string') {
        const args = parseJsonObject(block.arguments)
        toolsUsed.push(formatToolSummary(block.name, args))
        if (who.role === 'orchestrator' && args) {
          this.extractOrchestratorRefs(args, extractedTriggers, id => { extractedTicketId ??= id })
        }
      }
    }

    let ticketId = who.ticketId ?? extractedTicketId
    let evalId: string | null = null
    let decisionId: string | null = null
    if (who.role === 'orchestrator') {
      const resolved = this.resolveOrchestratorLinks(extractedTriggers)
      evalId = resolved.evalId
      decisionId = resolved.decisionId
      ticketId ??= resolved.ticketId
    }

    const ticket = ticketId ? this.host.store.tickets.get(ticketId) : undefined
    const issueNumber = ticketIssueNumber(this.host.store, ticket)
    const stage: TelemetryStage = who.role === 'orchestrator' ? 'assessment' : 'superagent'

    const inserted = this.host.store.db.prepare(`
      INSERT INTO token_call (
        at, session_id, role, stage, ticket_id, issue_number, eval_id, decision_id,
        turn, step, provider, model, context_tokens, context_window, context_ratio, projected_tokens,
        breakdown_system, breakdown_tools, breakdown_message,
        input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, total_tokens,
        duration_ms, tool_ms, tool_calls, tools_used, thinking_preview, text_preview,
        usage_source, attempt_failed, interrupted
      ) VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?,
        ?, ?, ?, ?, ?, ?,
        ?, 0, 0, ?, ?, ?,
        ?, ?, ?
      )
    `).run(
      isoAt(eventTime), sessionId, who.role, stage, ticketId, issueNumber, evalId, decisionId,
      turn, step, route.provider, route.model, contextTokens, contextWindow, contextRatio, projectedTokens,
      asInt(breakdown?.systemTokens), asInt(breakdown?.toolsTokens), asInt(breakdown?.messageTokens),
      inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens, reasoningTokens, totalTokens,
      durationMs,
      toolsUsed.length ? JSON.stringify(toolsUsed) : null,
      thinkingParts.length ? truncate(thinkingParts.join('\n'), PREVIEW_MAX) : null,
      textParts.length ? truncate(textParts.join('\n'), PREVIEW_MAX) : null,
      hasUsage ? 'actual' : 'missing',
      attemptFailed ? 1 : 0,
      data.interrupted === true ? 1 : 0,
    )

    const rowId = Number(inserted.lastInsertRowid)
    if (stepKey && !attemptFailed) {
      this.stepCallRows.set(stepKey, rowId)
      trimMap(this.stepCallRows)
    }
    if (who.role === 'orchestrator' && !decisionId) {
      if (evalId) this.rememberPending(this.pendingEvalRows, evalId, rowId)
      for (const triggerId of extractedTriggers) this.rememberPending(this.pendingTriggerRows, triggerId, rowId)
    }
    this.host.onChange?.()
  }

  private extractOrchestratorRefs(
    args: Record<string, unknown>,
    triggers: string[],
    onTicket: (ticketId: string) => void,
  ): void {
    const triggerId = asString(args.trigger_id)
    if (triggerId) triggers.push(triggerId)
    const ticketId = asString(args.ticket_id)
    if (ticketId) onTicket(ticketId)
    if (Array.isArray(args.decisions)) {
      for (const item of args.decisions) {
        const entry = asRecord(item)
        const itemTrigger = asString(entry?.trigger_id)
        if (itemTrigger) triggers.push(itemTrigger)
        const itemTicket = asString(entry?.ticket_id)
        if (itemTicket) onTicket(itemTicket)
      }
    }
  }

  private resolveOrchestratorLinks(triggerIds: readonly string[]): {
    evalId: string | null; decisionId: string | null; ticketId: string | null
  } {
    for (const triggerId of triggerIds) {
      const disposition = this.host.store.triggers.disposition(triggerId)
      const evalId = disposition?.evalId ?? null
      const decisionId = disposition?.decisionId ?? null
      const decision = decisionId ? this.host.store.decisions.get(decisionId) : undefined
      if (evalId || decisionId) {
        return { evalId, decisionId, ticketId: decision?.ticketId ?? null }
      }
    }
    // If no tool call named a trigger yet, associate with the sole active delivered evaluation when unambiguous.
    const active = this.host.store.threads.active()
      .map(thread => thread.evaluating)
      .filter((item): item is NonNullable<typeof item> => !!item?.delivered)
    if (active.length === 1) return { evalId: active[0]!.id, decisionId: null, ticketId: null }
    return { evalId: null, decisionId: null, ticketId: null }
  }

  private observeOrchestratorToolCall(name: string, args: Record<string, unknown>, callRowId: number | undefined): void {
    const triggers: string[] = []
    let ticketId: string | null = null
    this.extractOrchestratorRefs(args, triggers, id => { ticketId ??= id })
    const resolved = this.resolveOrchestratorLinks(triggers)
    if (name === 'orchestrator_eval_read' && resolved.evalId) {
      const timing = this.evalTimings.get(resolved.evalId)
      if (timing) timing.reads.push(formatToolSummary(name, args).slice(`${name}(`.length, -1))
    }
    if (callRowId !== undefined) {
      const targetTicket = ticketId ?? resolved.ticketId
      const issueNumber = targetTicket ? ticketIssueNumber(this.host.store, this.host.store.tickets.get(targetTicket)) : null
      if (resolved.evalId || resolved.decisionId || targetTicket) {
        this.host.store.db.prepare(`
          UPDATE token_call
          SET eval_id = COALESCE(eval_id, ?),
              decision_id = COALESCE(decision_id, ?),
              ticket_id = COALESCE(ticket_id, ?),
              issue_number = COALESCE(issue_number, ?)
          WHERE id = ?
        `).run(resolved.evalId, resolved.decisionId, targetTicket, issueNumber, callRowId)
      }
      if (!resolved.decisionId) {
        if (resolved.evalId) this.rememberPending(this.pendingEvalRows, resolved.evalId, callRowId)
        for (const triggerId of triggers) this.rememberPending(this.pendingTriggerRows, triggerId, callRowId)
      }
    }
  }

  private rememberPending(map: Map<string, number[]>, key: string, rowId: number): void {
    const list = map.get(key)
    if (list) { if (!list.includes(rowId)) list.push(rowId) }
    else { map.set(key, [rowId]); trimMap(map) }
  }

  private backfillOrchestratorCalls(
    evalId: string,
    decisionId: string,
    ticketId: string | null,
    issueNumber: number | null,
    triggerIds: readonly string[],
  ): void {
    const rowIds = new Set<number>(this.pendingEvalRows.get(evalId) ?? [])
    this.pendingEvalRows.delete(evalId)
    for (const triggerId of triggerIds) {
      for (const id of this.pendingTriggerRows.get(triggerId) ?? []) rowIds.add(id)
      this.pendingTriggerRows.delete(triggerId)
    }
    if (!rowIds.size) return
    const update = this.host.store.db.prepare(`
      UPDATE token_call
      SET eval_id = COALESCE(eval_id, ?),
          decision_id = COALESCE(decision_id, ?),
          ticket_id = COALESCE(ticket_id, ?),
          issue_number = COALESCE(issue_number, ?)
      WHERE id = ?
    `)
    for (const id of rowIds) update.run(evalId, decisionId, ticketId, issueNumber, id)
  }

  private observeCompactionEvent(
    session: Session,
    who: { role: TelemetryRole; ticketId: string | null },
    type: string,
    eventTime: number,
    data: Record<string, unknown>,
  ): void {
    const sessionId = String(session.id)
    const pressure = this.readProjection(session, 'contextPressure')
    const currentTokens = asInt(pressure?.projectedTokens) ?? asInt(pressure?.pressureTokens) ?? this.lastContextTokens.get(sessionId) ?? null

    if (type === 'compaction/start') {
      this.compactions.set(sessionId, { startedAt: eventTime, beforeTokens: currentTokens })
      trimMap(this.compactions)
      return
    }

    if (type === 'compaction/summary' || type === 'compaction/prune') {
      const kind: 'summary' | 'prune' = type === 'compaction/summary' ? 'summary' : 'prune'
      const shadowedTokens = asInt(data.shadowedTokenCount)
      const usage = asRecord(data.usage)
      const summaryInputTokens = asInt(usage?.inputTokens)
      const summaryOutputTokens = asInt(usage?.outputTokens)
      const summaryCacheReadTokens = asInt(usage?.cacheReadTokens)

      if (kind === 'summary' && summaryInputTokens !== null && summaryOutputTokens !== null) {
        const ticket = who.ticketId ? this.host.store.tickets.get(who.ticketId) : undefined
        const issueNumber = ticketIssueNumber(this.host.store, ticket)
        const total = asInt(usage?.totalTokens) ?? (summaryInputTokens + summaryOutputTokens + (summaryCacheReadTokens ?? 0))
        this.host.store.db.prepare(`
          INSERT INTO token_call (
            at, session_id, role, stage, ticket_id, issue_number, eval_id, decision_id,
            turn, step, provider, model, context_tokens, context_window, context_ratio, projected_tokens,
            breakdown_system, breakdown_tools, breakdown_message,
            input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, total_tokens,
            duration_ms, tool_ms, tool_calls, tools_used, thinking_preview, text_preview,
            usage_source, attempt_failed, interrupted
          ) VALUES (
            ?, ?, ?, 'compaction', ?, ?, NULL, NULL,
            NULL, NULL, ?, ?, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL,
            ?, ?, ?, ?, ?, ?,
            NULL, 0, 0, NULL, NULL, NULL,
            'actual', 0, 0
          )
        `).run(
          isoAt(eventTime), sessionId, who.role, who.ticketId, issueNumber,
          asString(data.provider), asString(data.model),
          summaryInputTokens, summaryOutputTokens, summaryCacheReadTokens,
          asInt(usage?.cacheWriteTokens), asInt(usage?.reasoningTokens), total,
        )
      }

      const pending = this.compactions.get(sessionId)
      if (pending) {
        pending.kind = kind
        pending.shadowedTokens = shadowedTokens
        pending.summaryInputTokens = summaryInputTokens
        pending.summaryOutputTokens = summaryOutputTokens
        pending.summaryCacheReadTokens = summaryCacheReadTokens
        pending.afterTokens = currentTokens
        return
      }

      // Standalone prune/summary without an opening compaction/start event.
      this.flushCompaction(who, sessionId, eventTime, {
        startedAt: eventTime,
        beforeTokens: currentTokens,
        kind,
        shadowedTokens,
        summaryInputTokens,
        summaryOutputTokens,
        summaryCacheReadTokens,
        afterTokens: currentTokens !== null && shadowedTokens !== null ? Math.max(0, currentTokens - shadowedTokens) : null,
      }, null)
      return
    }

    if (type === 'compaction/end') {
      const pending = this.compactions.get(sessionId)
      this.compactions.delete(sessionId)
      if (!pending) return
      const afterTokens = currentTokens ?? pending.afterTokens
        ?? (pending.beforeTokens !== null && pending.shadowedTokens != null
          ? Math.max(0, pending.beforeTokens - pending.shadowedTokens) : null)
      const error = asString(data.error) ?? (asRecord(data.error) ? asString(asRecord(data.error)?.message) : null)
      this.flushCompaction(who, sessionId, eventTime, { ...pending, afterTokens }, error)
    }
  }

  private flushCompaction(
    who: { role: TelemetryRole; ticketId: string | null },
    sessionId: string,
    endedAtMs: number,
    entry: PendingCompaction,
    error: string | null,
  ): void {
    const ticket = who.ticketId ? this.host.store.tickets.get(who.ticketId) : undefined
    const issueNumber = ticketIssueNumber(this.host.store, ticket)
    const before = entry.beforeTokens
    const after = entry.afterTokens ?? null
    const ratio = before !== null && before > 0 && after !== null ? Number((after / before).toFixed(4)) : null
    const durationMs = Math.max(0, Math.round(endedAtMs - entry.startedAt))
    this.host.store.db.prepare(`
      INSERT INTO token_compaction (
        at, session_id, role, ticket_id, issue_number, kind,
        before_tokens, after_tokens, shadowed_tokens, ratio, duration_ms,
        summary_input_tokens, summary_output_tokens, summary_cache_read_tokens, error
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      isoAt(endedAtMs), sessionId, who.role, who.ticketId, issueNumber, entry.kind ?? 'summary',
      before, after, entry.shadowedTokens ?? null, ratio, durationMs,
      entry.summaryInputTokens ?? null, entry.summaryOutputTokens ?? null, entry.summaryCacheReadTokens ?? null,
      error ? truncate(error, SUMMARY_MAX) : null,
    )
    this.host.onChange?.()
  }

  private insertStageEvent(entry: {
    at: string
    stage: 'eval' | 'prepare' | 'report' | 'subagent' | 'ticket_end'
    ticketId: string | null
    issueNumber: number | null
    evalId: string | null
    decisionId: string | null
    sessionId: string | null
    startedAt: string | null
    endedAt: string | null
    durationMs: number | null
    outcome: string | null
    summary: string | null
    detail: Record<string, unknown> | null
  }): void {
    this.host.store.db.prepare(`
      INSERT INTO stage_event (
        at, stage, ticket_id, issue_number, eval_id, decision_id, session_id,
        started_at, ended_at, duration_ms, outcome, summary, detail_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      entry.at, entry.stage, entry.ticketId, entry.issueNumber, entry.evalId, entry.decisionId, entry.sessionId,
      entry.startedAt, entry.endedAt, entry.durationMs, entry.outcome, entry.summary,
      entry.detail ? JSON.stringify(entry.detail) : null,
    )
    this.host.onChange?.()
  }
}
