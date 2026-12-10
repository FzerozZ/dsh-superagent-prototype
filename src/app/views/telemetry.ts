/** Read-only telemetry aggregation and incremental push payload builder for external Cloudflare Worker dashboards. */
import { latestReport, liveTicket, ticketStage, type Ticket } from '../../core/index.ts'
import { pullOf } from '../../sources/github-pull.ts'
import type { Store } from '../store.ts'
import { ticketIssueNumber } from '../token-metrics.ts'

export interface TelemetryPushQuery {
  afterCallId?: number
  afterCompactionId?: number
  afterStageId?: number
  limit?: number
  since?: string
}

interface TokenTotals {
  input: number
  output: number
  cache_read: number | null
  cache_write: number | null
  reasoning: number | null
  total: number
  cache_hit_ratio: number | null
  calls: number
  failed_attempts: number
  llm_ms: number
  tool_ms: number
}

interface StageBucket {
  input: number
  output: number
  cache_read: number | null
  total: number
  calls: number
  llm_ms: number
  tool_ms: number
}

const numOrZero = (value: unknown): number => typeof value === 'number' && Number.isFinite(value) ? value : 0
const numOrNull = (value: unknown): number | null => typeof value === 'number' && Number.isFinite(value) ? value : null
const strOrNull = (value: unknown): string | null => typeof value === 'string' && value.length > 0 ? value : null

function safeJson<T>(raw: unknown): T | null {
  if (typeof raw !== 'string' || !raw) return null
  try { return JSON.parse(raw) as T } catch { return null }
}

function cacheHitRatio(input: number, cacheRead: number | null, cacheWrite: number | null): number | null {
  if (cacheRead === null) return null
  const prompt = input + cacheRead + (cacheWrite ?? 0)
  return prompt > 0 ? Number((cacheRead / prompt).toFixed(4)) : null
}

function issueUrlOf(repository: string | undefined, issueNumber: number | null): string | null {
  if (!repository || issueNumber === null) return null
  return `https://github.com/${repository}/issues/${issueNumber}`
}

function prUrlOf(repository: string | undefined, prNumber: number | null): string | null {
  if (!repository || prNumber === null) return null
  return `https://github.com/${repository}/pull/${prNumber}`
}

type CodexStatus = 'pending' | 'running' | 'passed' | 'findings' | 'skipped' | null

function parseCodexStatus(text: string, kind: unknown): Exclude<CodexStatus, 'pending' | null> | null {
  if (/"status"\s*:\s*"running"/.test(text)) return 'running'
  if (/"status"\s*:\s*"completed"/.test(text)) {
    if (/"has_unresolved_findings"\s*:\s*true/.test(text) || /"has_any_findings"\s*:\s*true/.test(text)) return 'findings'
    return 'passed'
  }
  if (/create an environment|no codex environment|review was skipped/i.test(text)) return 'skipped'
  if (kind === 'inline' || kind === 'review') return 'findings'
  return null
}

function codexStatusOf(store: Store, ticket: Ticket, prNumber: number | null): CodexStatus {
  if (prNumber === null) return null
  for (let i = ticket.inputs.length - 1; i >= 0; i--) {
    const input = ticket.inputs[i]!
    if (input.kind !== 'trigger') continue
    const trigger = store.triggers.get(input.triggerId)
    if (!trigger || trigger.source !== 'github') continue
    if (!trigger.actor.id.toLowerCase().includes('codex')) continue
    const parsed = parseCodexStatus(trigger.text, trigger.meta.kind)
    if (parsed) return parsed
  }
  return 'pending'
}

function aggregateRow(row: Record<string, unknown> | undefined): TokenTotals {
  const input = numOrZero(row?.input)
  const output = numOrZero(row?.output)
  const hasCacheRead = numOrZero(row?.cache_read_count) > 0
  const hasCacheWrite = numOrZero(row?.cache_write_count) > 0
  const hasReasoning = numOrZero(row?.reasoning_count) > 0
  const cacheRead = hasCacheRead ? numOrZero(row?.cache_read) : null
  const cacheWrite = hasCacheWrite ? numOrZero(row?.cache_write) : null
  const reasoning = hasReasoning ? numOrZero(row?.reasoning) : null
  const total = numOrZero(row?.total) || (input + output + (cacheRead ?? 0) + (cacheWrite ?? 0))
  return {
    input,
    output,
    cache_read: cacheRead,
    cache_write: cacheWrite,
    reasoning,
    total,
    cache_hit_ratio: cacheHitRatio(input, cacheRead, cacheWrite),
    calls: numOrZero(row?.calls),
    failed_attempts: numOrZero(row?.failed_attempts),
    llm_ms: numOrZero(row?.llm_ms),
    tool_ms: numOrZero(row?.tool_ms),
  }
}

const AGGREGATE_SELECT = `
  COALESCE(SUM(input_tokens), 0) AS input,
  COALESCE(SUM(output_tokens), 0) AS output,
  COALESCE(SUM(cache_read_tokens), 0) AS cache_read,
  COUNT(cache_read_tokens) AS cache_read_count,
  COALESCE(SUM(cache_write_tokens), 0) AS cache_write,
  COUNT(cache_write_tokens) AS cache_write_count,
  COALESCE(SUM(reasoning_tokens), 0) AS reasoning,
  COUNT(reasoning_tokens) AS reasoning_count,
  COALESCE(SUM(total_tokens), 0) AS total,
  COUNT(*) AS calls,
  COALESCE(SUM(attempt_failed), 0) AS failed_attempts,
  COALESCE(SUM(duration_ms), 0) AS llm_ms,
  COALESCE(SUM(tool_ms), 0) AS tool_ms
`

function buildBucket(row: Record<string, unknown>): StageBucket {
  const input = numOrZero(row.input)
  const output = numOrZero(row.output)
  const cacheRead = numOrZero(row.cache_read_count) > 0 ? numOrZero(row.cache_read) : null
  return {
    input,
    output,
    cache_read: cacheRead,
    total: numOrZero(row.total) || (input + output + (cacheRead ?? 0)),
    calls: numOrZero(row.calls),
    llm_ms: numOrZero(row.llm_ms),
    tool_ms: numOrZero(row.tool_ms),
  }
}

function buildTaskSnapshot(store: Store, ticket: Ticket, repository: string | undefined) {
  const issueNumber = ticketIssueNumber(store, ticket)
  const issueUrl = issueUrlOf(repository, issueNumber)
  const prNumber = pullOf(ticket) ?? null
  const prUrl = prUrlOf(repository, prNumber)
  const codexStatus = codexStatusOf(store, ticket, prNumber)
  const totalsRow = store.db.prepare(`SELECT ${AGGREGATE_SELECT} FROM token_call WHERE ticket_id = ?`).get(ticket.id) as Record<string, unknown> | undefined
  const totals = aggregateRow(totalsRow)

  const byStage: Record<string, StageBucket> = {}
  for (const row of store.db.prepare(`SELECT stage, ${AGGREGATE_SELECT} FROM token_call WHERE ticket_id = ? GROUP BY stage`).all(ticket.id) as Record<string, unknown>[]) {
    byStage[String(row.stage)] = buildBucket(row)
  }

  const byRole: Record<string, StageBucket> = {}
  for (const row of store.db.prepare(`SELECT role, ${AGGREGATE_SELECT} FROM token_call WHERE ticket_id = ? GROUP BY role`).all(ticket.id) as Record<string, unknown>[]) {
    byRole[String(row.role)] = buildBucket(row)
  }

  const latestContext = store.db.prepare(`
    SELECT context_tokens, context_window, context_ratio
    FROM token_call
    WHERE ticket_id = ? AND role = 'worker' AND context_tokens IS NOT NULL
    ORDER BY id DESC LIMIT 1
  `).get(ticket.id) as Record<string, unknown> | undefined

  const compactionStats = store.db.prepare(`
    SELECT COUNT(*) AS count, (SELECT ratio FROM token_compaction WHERE ticket_id = ? AND ratio IS NOT NULL ORDER BY id DESC LIMIT 1) AS last_ratio
    FROM token_compaction WHERE ticket_id = ?
  `).get(ticket.id, ticket.id) as Record<string, unknown> | undefined

  const stageRows = store.db.prepare(`
    SELECT id, at, stage, started_at, ended_at, duration_ms, outcome, summary, detail_json
    FROM stage_event WHERE ticket_id = ? ORDER BY id ASC
  `).all(ticket.id) as Record<string, unknown>[]

  const stage = ticketStage(ticket)
  const report = latestReport(ticket)
  return {
    ticket_id: ticket.id,
    title: ticket.title,
    issue_number: issueNumber,
    issue_url: issueUrl,
    pr_number: prNumber,
    pr_url: prUrl,
    codex_status: codexStatus,
    status: liveTicket(ticket) ? 'open' : 'ended',
    stage: stage.stage,
    action: 'action' in stage ? stage.action : null,
    outcome: ticket.ended?.outcome ?? report?.state ?? null,
    summary: report?.summary ?? ticket.ended?.reason ?? '',
    created_at: ticket.createdAt,
    updated_at: ticket.updatedAt,
    ended_at: ticket.ended?.at ?? null,
    tokens: {
      ...totals,
      context_tokens: numOrNull(latestContext?.context_tokens),
      context_window: numOrNull(latestContext?.context_window),
      context_ratio: numOrNull(latestContext?.context_ratio),
      by_stage: byStage,
      by_role: byRole,
      compactions: numOrZero(compactionStats?.count),
      last_compaction_ratio: numOrNull(compactionStats?.last_ratio),
    },
    stages: stageRows.map(row => ({
      id: Number(row.id),
      at: String(row.at),
      stage: String(row.stage),
      started_at: strOrNull(row.started_at),
      ended_at: strOrNull(row.ended_at),
      duration_ms: numOrNull(row.duration_ms),
      outcome: strOrNull(row.outcome),
      summary: strOrNull(row.summary),
      detail: safeJson<Record<string, unknown>>(row.detail_json),
    })),
  }
}

/**
 * Builds the combined snapshot + incremental feed payload for pushing to an external Cloudflare Worker console
 * (`POST /api/ingest/push`): global heartbeat totals, team-level stage rollup, per-ticket token/stage snapshots,
 * and cursor-paginated `token_calls`, `token_compactions`, and `stage_events`.
 */
export function telemetryPush(store: Store, repository: string | undefined, query: TelemetryPushQuery = {}) {
  const afterCallId = Math.max(0, Math.floor(query.afterCallId ?? 0))
  const afterCompactionId = Math.max(0, Math.floor(query.afterCompactionId ?? 0))
  const afterStageId = Math.max(0, Math.floor(query.afterStageId ?? 0))
  const limit = Math.min(500, Math.max(1, Math.floor(query.limit ?? 200)))
  const since = query.since ?? ''

  const globalTotalsRow = store.db.prepare(`SELECT ${AGGREGATE_SELECT} FROM token_call`).get() as Record<string, unknown> | undefined
  const totalCompactions = numOrZero((store.db.prepare('SELECT COUNT(*) AS n FROM token_compaction').get() as Record<string, unknown> | undefined)?.n)
  const tokensTotal = { ...aggregateRow(globalTotalsRow), compactions: totalCompactions }

  const whereSince = since ? 'WHERE at >= ?' : ''
  const sinceArgs = since ? [since] : []

  const pipelineByRole: Record<string, StageBucket> = {}
  for (const row of store.db.prepare(`SELECT role, ${AGGREGATE_SELECT} FROM token_call ${whereSince} GROUP BY role`).all(...sinceArgs) as Record<string, unknown>[]) {
    pipelineByRole[String(row.role)] = buildBucket(row)
  }

  const pipelineByStage: Record<string, StageBucket> = {}
  for (const row of store.db.prepare(`SELECT stage, ${AGGREGATE_SELECT} FROM token_call ${whereSince} GROUP BY stage`).all(...sinceArgs) as Record<string, unknown>[]) {
    pipelineByStage[String(row.stage)] = buildBucket(row)
  }

  const stageOutcomes: Record<string, { count: number; total_duration_ms: number; outcomes: Record<string, number> }> = {}
  for (const row of store.db.prepare(`
    SELECT stage, outcome, COUNT(*) AS count, COALESCE(SUM(duration_ms), 0) AS duration_ms
    FROM stage_event ${whereSince}
    GROUP BY stage, outcome
  `).all(...sinceArgs) as Record<string, unknown>[]) {
    const stageName = String(row.stage)
    const bucket = stageOutcomes[stageName] ??= { count: 0, total_duration_ms: 0, outcomes: {} }
    const count = numOrZero(row.count)
    bucket.count += count
    bucket.total_duration_ms += numOrZero(row.duration_ms)
    const outcomeKey = strOrNull(row.outcome) ?? 'unknown'
    bucket.outcomes[outcomeKey] = (bucket.outcomes[outcomeKey] ?? 0) + count
  }

  const tasks = store.tickets.list().slice(0, 100).map(ticket => buildTaskSnapshot(store, ticket, repository))

  const callRows = store.db.prepare(`
    SELECT * FROM token_call WHERE id > ? ORDER BY id ASC LIMIT ?
  `).all(afterCallId, limit) as Record<string, unknown>[]
  const tokenCalls = callRows.map(row => {
    const issueNumber = numOrNull(row.issue_number)
    return {
      id: Number(row.id),
      at: String(row.at),
      session_id: String(row.session_id),
      role: String(row.role),
      stage: String(row.stage),
      ticket_id: strOrNull(row.ticket_id),
      issue_number: issueNumber,
      issue_url: issueUrlOf(repository, issueNumber),
      eval_id: strOrNull(row.eval_id),
      decision_id: strOrNull(row.decision_id),
      turn: numOrNull(row.turn),
      step: numOrNull(row.step),
      provider: strOrNull(row.provider),
      model: strOrNull(row.model),
      context_tokens: numOrNull(row.context_tokens),
      context_window: numOrNull(row.context_window),
      context_ratio: numOrNull(row.context_ratio),
      projected_tokens: numOrNull(row.projected_tokens),
      breakdown: row.breakdown_system != null || row.breakdown_tools != null || row.breakdown_message != null
        ? { system: numOrNull(row.breakdown_system), tools: numOrNull(row.breakdown_tools), message: numOrNull(row.breakdown_message) }
        : null,
      input: numOrNull(row.input_tokens),
      output: numOrNull(row.output_tokens),
      cache_read: numOrNull(row.cache_read_tokens),
      cache_write: numOrNull(row.cache_write_tokens),
      reasoning: numOrNull(row.reasoning_tokens),
      total: numOrNull(row.total_tokens),
      duration_ms: numOrNull(row.duration_ms),
      tool_ms: numOrZero(row.tool_ms),
      tool_calls: numOrZero(row.tool_calls),
      tools_used: safeJson<string[]>(row.tools_used) ?? [],
      thinking_preview: strOrNull(row.thinking_preview),
      text_preview: strOrNull(row.text_preview),
      source: String(row.usage_source),
      attempt_failed: numOrZero(row.attempt_failed) === 1,
      interrupted: numOrZero(row.interrupted) === 1,
    }
  })

  const compactionRows = store.db.prepare(`
    SELECT * FROM token_compaction WHERE id > ? ORDER BY id ASC LIMIT ?
  `).all(afterCompactionId, limit) as Record<string, unknown>[]
  const tokenCompactions = compactionRows.map(row => {
    const issueNumber = numOrNull(row.issue_number)
    return {
      id: Number(row.id),
      at: String(row.at),
      session_id: String(row.session_id),
      role: String(row.role),
      ticket_id: strOrNull(row.ticket_id),
      issue_number: issueNumber,
      issue_url: issueUrlOf(repository, issueNumber),
      kind: String(row.kind),
      before: numOrNull(row.before_tokens),
      after: numOrNull(row.after_tokens),
      shadowed: numOrNull(row.shadowed_tokens),
      ratio: numOrNull(row.ratio),
      duration_ms: numOrNull(row.duration_ms),
      summary_input: numOrNull(row.summary_input_tokens),
      summary_output: numOrNull(row.summary_output_tokens),
      summary_cache_read: numOrNull(row.summary_cache_read_tokens),
      error: strOrNull(row.error),
      source: 'estimated' as const,
    }
  })

  const stageEventRows = store.db.prepare(`
    SELECT * FROM stage_event WHERE id > ? ORDER BY id ASC LIMIT ?
  `).all(afterStageId, limit) as Record<string, unknown>[]
  const stageEvents = stageEventRows.map(row => {
    const issueNumber = numOrNull(row.issue_number)
    return {
      id: Number(row.id),
      at: String(row.at),
      stage: String(row.stage),
      ticket_id: strOrNull(row.ticket_id),
      issue_number: issueNumber,
      issue_url: issueUrlOf(repository, issueNumber),
      eval_id: strOrNull(row.eval_id),
      decision_id: strOrNull(row.decision_id),
      session_id: strOrNull(row.session_id),
      started_at: strOrNull(row.started_at),
      ended_at: strOrNull(row.ended_at),
      duration_ms: numOrNull(row.duration_ms),
      outcome: strOrNull(row.outcome),
      summary: strOrNull(row.summary),
      detail: safeJson<Record<string, unknown>>(row.detail_json),
    }
  })

  return {
    generated_at: new Date().toISOString(),
    repository: repository ?? null,
    heartbeat: { tokens_total: tokensTotal },
    pipeline: {
      by_role: pipelineByRole,
      by_stage: pipelineByStage,
      stages: stageOutcomes,
    },
    tasks,
    token_calls: tokenCalls,
    token_compactions: tokenCompactions,
    stage_events: stageEvents,
    watermarks: {
      last_call_id: tokenCalls.at(-1)?.id ?? afterCallId,
      last_compaction_id: tokenCompactions.at(-1)?.id ?? afterCompactionId,
      last_stage_id: stageEvents.at(-1)?.id ?? afterStageId,
    },
  }
}

export type TelemetryPushView = ReturnType<typeof telemetryPush>
