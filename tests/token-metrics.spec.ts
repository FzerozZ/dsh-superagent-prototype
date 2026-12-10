/** Tests for TokenMetrics collection (orchestrator/worker/subagent/compaction/stage events) and `/orchestrator/api/telemetry/push`. */
import { afterEach, expect, it, vi } from 'vitest'
import { startRuntime, feishu, type Host } from './fixtures/host.ts'
import type { TelemetryPushView } from '../src/app/views/telemetry.ts'

let host: Host | undefined
afterEach(async () => { await host?.stop(); host = undefined })

function makeSession(
  id: string,
  extra: { parentSession?: string; provider?: string; model?: string; contextWindow?: number } = {},
) {
  return {
    id,
    header: { version: 4, id, createdAt: Date.now(), isSeeded: false, ...(extra.parentSession ? { parentSession: extra.parentSession } : {}) },
    requestContext: () => extra.provider || extra.model || extra.contextWindow
      ? { provider: extra.provider ?? 'ark', model: extra.model ?? 'doubao-seed', contextWindow: extra.contextWindow ?? 262144 }
      : undefined,
    requestHeader: () => extra.provider || extra.model
      ? { config: { provider: extra.provider ?? 'ark', model: extra.model ?? 'doubao-seed' } }
      : undefined,
  }
}

it('collects orchestrator, worker, subagent, compaction, and stage analysis end-to-end and serves incremental Worker push payloads', async () => {
  host = await startRuntime()
  const { runtime, ctx } = host

  // Provide fake sessionProjections to verify contextPressure & contextBreakdown reads.
  const pressures = new Map<string, Record<string, unknown>>()
  const breakdowns = new Map<string, Record<string, unknown>>()
  ctx.reflect.provide('sessionProjections', {
    stateOf: (session: { id: string }, key: string) => key === 'contextPressure'
      ? pressures.get(session.id)
      : key === 'contextBreakdown' ? breakdowns.get(session.id) : undefined,
  })

  // 1. Trigger arrives and enters Eval.
  const trigger = feishu('1', '@bot 修一下登录回归')
  runtime.receive(trigger)
  await runtime.idle()

  const masterSession = makeSession(runtime.masterId, { provider: 'ark', model: 'doubao-seed-2.0', contextWindow: 262144 })
  pressures.set(runtime.masterId, { pressureTokens: 12000, projectedTokens: 12500, contextWindow: 262144 })
  breakdowns.set(runtime.masterId, { systemTokens: 3000, toolsTokens: 2000, messageTokens: 7000 })

  const t0 = Date.parse('2026-12-10T01:00:00.000Z')
  ctx.emit('session/event', masterSession as never, { type: 'step/start', seq: 1, time: t0, data: { turn: 1, step: 1 } } as never)
  ctx.emit('session/event', masterSession as never, {
    type: 'assistant/message',
    seq: 2,
    time: t0 + 1800,
    data: {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        source: { kind: 'model', provider: 'ark', model: 'doubao-seed-2.0' },
        content: [
          { type: 'reasoning', text: 'Alice explicitly asked to fix login regression; checking auth.ts before routing.' },
          { type: 'text', text: 'Will accept and dispatch to worker.' },
          { type: 'tool-call', id: 'tc_read', name: 'orchestrator_eval_read', arguments: JSON.stringify({ trigger_id: trigger.id, resource: 'file', path: 'src/auth.ts' }) },
        ],
      },
      stream: [],
      usage: { inputTokens: 800, outputTokens: 220, cacheReadTokens: 11200, totalTokens: 12220 },
    },
  } as never)
  ctx.emit('session/event', masterSession as never, {
    type: 'tool/call', seq: 3, time: t0 + 1850,
    data: { turn: 1, step: 1, callId: 'tc_read', name: 'orchestrator_eval_read', arguments: JSON.stringify({ trigger_id: trigger.id, resource: 'file', path: 'src/auth.ts' }) },
  } as never)
  ctx.emit('session/event', masterSession as never, {
    type: 'tool/result', seq: 4, time: t0 + 2150,
    data: { turn: 1, step: 1, message: { role: 'tool', toolCallId: 'tc_read', content: [{ type: 'text', text: 'ok' }] } },
  } as never)

  // Main Session accepts the trigger, creating a Ticket (which also runs prepareDirectory and triggers backfill).
  const routed = await host.route({ kind: 'accept', trigger_id: trigger.id, title: '修复登录回归', worktree_name: 'fix-login', acknowledgement: '收到，开始修复登录回归。' })
  await runtime.idle()
  const ticketId = (routed.ticket as { ticket_id: string }).ticket_id
  const workerId = `worker-${ticketId}`

  // Bind a GitHub PR thread so issue_number & issue_url resolve on subsequent events.
  runtime.engine.bindThread(ticketId, { source: 'github', id: '42' }, true)

  // 2. Worker executes step (97% cacheRead, reasoningTokens absent), calls a subagent, retries once, and compacts.
  const workerSession = makeSession(workerId, { provider: 'ark', model: 'doubao-seed-2.0', contextWindow: 262144 })
  pressures.set(workerId, { pressureTokens: 100000, projectedTokens: 105000, contextWindow: 262144 })
  const t1 = t0 + 10_000
  ctx.emit('session/event', workerSession as never, { type: 'step/start', seq: 1, time: t1, data: { turn: 1, step: 1 } } as never)
  // Failed retry attempt with usage.
  ctx.emit('session/event', workerSession as never, {
    type: 'assistant/attempt', seq: 2, time: t1 + 900,
    data: { turn: 1, step: 1, stream: [], usage: { inputTokens: 500, outputTokens: 20, cacheReadTokens: 9500, totalTokens: 10020 } },
  } as never)
  // Successful worker step with 97% cache hit.
  ctx.emit('session/event', workerSession as never, {
    type: 'assistant/message', seq: 3, time: t1 + 4200,
    data: {
      turn: 1, step: 1,
      message: {
        role: 'assistant',
        source: { kind: 'model', provider: 'ark', model: 'doubao-seed-2.0' },
        content: [
          { type: 'reasoning', text: 'Spawning subagent to inspect session cookie race.' },
          { type: 'tool-call', id: 'tc_sub', name: 'subagent', arguments: JSON.stringify({ prompt: 'Inspect auth cookie refresh race' }) },
        ],
      },
      stream: [],
      usage: { inputTokens: 3000, outputTokens: 600, cacheReadTokens: 97000, totalTokens: 100600 },
    },
  } as never)
  ctx.emit('session/event', workerSession as never, {
    type: 'tool/call', seq: 4, time: t1 + 4250,
    data: { turn: 1, step: 1, callId: 'tc_sub', name: 'subagent', arguments: JSON.stringify({ prompt: 'Inspect auth cookie refresh race' }) },
  } as never)

  // Subagent child session (resolves to worker's ticket via parentSession).
  const subSession = makeSession('sub-child-1', { parentSession: workerId, provider: 'ark', model: 'doubao-seed-mini', contextWindow: 131072 })
  ctx.emit('session/event', subSession as never, { type: 'step/start', seq: 1, time: t1 + 4500, data: { turn: 1, step: 1 } } as never)
  ctx.emit('session/event', subSession as never, {
    type: 'assistant/message', seq: 2, time: t1 + 6000,
    data: {
      turn: 1, step: 1,
      message: { role: 'assistant', source: { kind: 'model', provider: 'ark', model: 'doubao-seed-mini' }, content: [{ type: 'text', text: 'Found missing lock in refreshToken().' }] },
      stream: [],
      usage: { inputTokens: 1200, outputTokens: 300, cacheReadTokens: 8800, totalTokens: 10300 },
    },
  } as never)

  ctx.emit('session/event', workerSession as never, {
    type: 'tool/result', seq: 5, time: t1 + 6250,
    data: { turn: 1, step: 1, message: { role: 'tool', toolCallId: 'tc_sub', content: [{ type: 'text', text: 'Found missing lock in refreshToken().' }] } },
  } as never)

  // Compaction summary event.
  pressures.set(workerId, { pressureTokens: 180000, projectedTokens: 185000, contextWindow: 262144 })
  ctx.emit('session/event', workerSession as never, { type: 'compaction/start', seq: 6, time: t1 + 7000, data: { compactionId: 'c1', turn: 1 } } as never)
  pressures.set(workerId, { pressureTokens: 180000, projectedTokens: 74000, contextWindow: 262144 })
  ctx.emit('session/event', workerSession as never, {
    type: 'compaction/summary', seq: 7, time: t1 + 8500,
    data: { shadowedTokenCount: 111000, provider: 'ark', model: 'doubao-seed-2.0', usage: { inputTokens: 2000, outputTokens: 400, cacheReadTokens: 40000, totalTokens: 42400 } },
  } as never)
  ctx.emit('session/event', workerSession as never, { type: 'compaction/end', seq: 8, time: t1 + 8600, data: { compactionId: 'c1' } } as never)

  // Unrelated DSH user session must be ignored completely.
  const unrelatedSession = makeSession('user-chat-999', { provider: 'ark', model: 'doubao-seed-2.0' })
  ctx.emit('session/event', unrelatedSession as never, {
    type: 'assistant/message', seq: 1, time: t1 + 9000,
    data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'hi' }] }, stream: [], usage: { inputTokens: 10, outputTokens: 5 } },
  } as never)

  // Worker reports progress AND ready (both must be preserved in stage_event!).
  await host.runTool(workerId, 'orchestrator_report', { state: 'progress', summary: '已定位 refreshToken 竞态，正在补充回归测试。' })
  await host.runTool(workerId, 'orchestrator_report', { state: 'ready', summary: '已修复竞态并通过全部单测。' })

  // 3. Query /orchestrator/api/telemetry/push and assert complete data & watermarks.
  const first = await host.api('GET', 'telemetry/push')
  expect(first.status).toBe(200)
  const payload = first.body as unknown as TelemetryPushView

  expect(payload.repository).toBe('acme/widgets')
  // 5 calls total: orchestrator(1) + worker attempt(1) + worker success(1) + subagent(1) + compaction summary(1); unrelated ignored!
  expect(payload.token_calls).toHaveLength(5)
  expect(payload.token_calls.some(call => call.session_id === 'user-chat-999')).toBe(false)

  // Orchestrator call backfilled with eval_id, decision_id, ticket_id, tool_ms, thinking_preview.
  const orchCall = payload.token_calls.find(call => call.role === 'orchestrator')!
  expect(orchCall).toMatchObject({
    stage: 'assessment',
    ticket_id: ticketId,
    context_tokens: 12000,
    context_window: 262144,
    input: 800,
    cache_read: 11200,
    output: 220,
    reasoning: null,
    duration_ms: 1800,
    tool_ms: 300,
    tool_calls: 1,
    source: 'actual',
    attempt_failed: false,
  })
  expect(orchCall.eval_id).toBeTruthy()
  expect(orchCall.decision_id).toBeTruthy()
  expect(orchCall.thinking_preview).toContain('fix login regression')
  expect(orchCall.tools_used).toEqual(['orchestrator_eval_read(file:src/auth.ts)'])

  // Worker attempt & success calls.
  const failedAttempt = payload.token_calls.find(call => call.attempt_failed)!
  expect(failedAttempt).toMatchObject({ role: 'worker', ticket_id: ticketId, issue_number: 42, issue_url: 'https://github.com/acme/widgets/issues/42', input: 500, cache_read: 9500 })
  const workerCall = payload.token_calls.find(call => call.role === 'worker' && !call.attempt_failed && call.stage === 'superagent')!
  expect(workerCall).toMatchObject({
    ticket_id: ticketId,
    issue_number: 42,
    context_tokens: 100000,
    input: 3000,
    cache_read: 97000,
    output: 600,
    duration_ms: 4200,
    tool_ms: 2000,
    tool_calls: 1,
  })

  // Subagent call attributed to parent worker's ticket.
  const subCall = payload.token_calls.find(call => call.role === 'subagent')!
  expect(subCall).toMatchObject({ ticket_id: ticketId, issue_number: 42, input: 1200, cache_read: 8800, output: 300, duration_ms: 1500 })

  // Compaction record.
  expect(payload.token_compactions).toHaveLength(1)
  expect(payload.token_compactions[0]).toMatchObject({
    role: 'worker',
    ticket_id: ticketId,
    issue_number: 42,
    kind: 'summary',
    before: 185000,
    after: 74000,
    shadowed: 111000,
    ratio: 0.4,
    duration_ms: 1600,
    summary_input: 2000,
    summary_output: 400,
    summary_cache_read: 40000,
    source: 'estimated',
  })

  // Stage events: eval (with reads!), prepare, subagent (with task & result!), report(progress), report(ready).
  const stages = payload.stage_events.map(item => `${item.stage}:${item.outcome}`)
  expect(stages).toEqual(expect.arrayContaining(['eval:accept', 'prepare:ok', 'subagent:completed', 'report:progress', 'report:ready']))
  const evalEvent = payload.stage_events.find(item => item.stage === 'eval')!
  expect(evalEvent.detail?.reads).toEqual(['file:src/auth.ts'])
  const subEvent = payload.stage_events.find(item => item.stage === 'subagent')!
  expect(subEvent.detail).toMatchObject({ task: 'Inspect auth cookie refresh race', result_preview: 'Found missing lock in refreshToken().', is_error: false })

  // Task snapshot aggregation (by_stage, by_role, cache_hit_ratio, compactions).
  expect(payload.tasks).toHaveLength(1)
  const task = payload.tasks[0]!
  expect(task.ticket_id).toBe(ticketId)
  expect(task.issue_url).toBe('https://github.com/acme/widgets/issues/42')
  expect(task.pr_number).toBe(42)
  expect(task.pr_url).toBe('https://github.com/acme/widgets/pull/42')
  expect(task.codex_status).toBe('pending')
  expect(task.tokens.calls).toBe(5)
  expect(task.tokens.failed_attempts).toBe(1)
  expect(task.tokens.compactions).toBe(1)
  expect(task.tokens.last_compaction_ratio).toBe(0.4)
  expect(task.tokens.cache_hit_ratio).toBeGreaterThan(0.9)
  expect(Object.keys(task.tokens.by_stage).sort()).toEqual(['assessment', 'compaction', 'superagent'])
  expect(Object.keys(task.tokens.by_role).sort()).toEqual(['orchestrator', 'subagent', 'worker'])

  // Watermark incremental fetch returns 0 new items when caught up.
  const { last_call_id, last_compaction_id, last_stage_id } = payload.watermarks
  const second = await host.api('GET', `telemetry/push?afterCallId=${last_call_id}&afterCompactionId=${last_compaction_id}&afterStageId=${last_stage_id}`)
  const delta = second.body as unknown as TelemetryPushView
  expect(delta.token_calls).toEqual([])
  expect(delta.token_compactions).toEqual([])
  expect(delta.stage_events).toEqual([])
  expect(delta.watermarks).toEqual(payload.watermarks)
})

it('isolates collector errors so broken projections or storage errors never crash session/event listeners', async () => {
  host = await startRuntime()
  const { runtime, ctx } = host
  ctx.reflect.provide('sessionProjections', { stateOf: () => { throw new Error('projection boom') } })
  const session = makeSession(runtime.masterId)
  expect(() => {
    ctx.emit('session/event', session as never, {
      type: 'assistant/message', seq: 1, time: Date.now(),
      data: { turn: 1, step: 1, message: { role: 'assistant', content: [] }, stream: [] },
    } as never)
  }).not.toThrow()
  const rows = runtime.store.db.prepare('SELECT usage_source FROM token_call').all()
  expect(rows).toEqual([{ usage_source: 'missing' }])
})

it('toggles Cloudflare Worker telemetry pushing via volatile config, sends bearer auth, and advances watermarks only on 2xx', async () => {
  host = await startRuntime()
  const { runtime, ctx } = host
  const sent: { url: string; auth: string | null; body: Record<string, unknown> }[] = []
  let failNext = false
  const fakeFetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const url = String(input)
    const headers = init?.headers as Record<string, string> | undefined
    sent.push({ url, auth: headers?.authorization ?? null, body: JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown> })
    if (failNext) return new Response('upstream error', { status: 500 })
    return Response.json({ ok: true })
  })
  vi.stubGlobal('fetch', fakeFetch)
  try {
    const session = makeSession(runtime.masterId, { provider: 'ark', model: 'doubao-seed-2.0', contextWindow: 262144 })
    ctx.emit('session/event', session as never, {
      type: 'assistant/message', seq: 1, time: Date.now(),
      data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'checking' }] }, stream: [], usage: { inputTokens: 100, outputTokens: 20, cacheReadTokens: 900 } },
    } as never)

    // 1. Disabled by default: POST telemetry/push does nothing and never calls fetch.
    const disabled = await host.api('POST', 'telemetry/push')
    expect(disabled.status).toBe(200)
    expect(disabled.body).toMatchObject({ pushed: false, batches: 0 })
    expect(fakeFetch).not.toHaveBeenCalled()

    // 2. Enable via volatile config without restart, simulate Worker 500 first (watermarks must NOT advance).
    const machine = runtime.machine as unknown as Record<string, { set(v: unknown): void }>
    machine.telemetryPushEnabled!.set(true)
    machine.telemetryPushUrl!.set('https://superagent-console.fzerolong.workers.dev/api/ingest/push')
    machine.telemetryPushToken!.set('secret-token-123')
    machine.telemetryPushInstanceId!.set('superagent-mac-local')
    failNext = true

    const failed = await host.api('POST', 'telemetry/push')
    expect(failed.body).toMatchObject({
      pushed: false,
      batches: 0,
      status: {
        enabled: true,
        instance_id: 'superagent-mac-local',
        consecutive_failures: 1,
        watermarks: { last_call_id: 0, last_compaction_id: 0, last_stage_id: 0 },
      },
    })
    expect((failed.body.status as { last_error: string }).last_error).toContain('HTTP 500')

    // 3. Worker recovers (200 OK): retries same batch, sends Bearer token & instance_id, advances watermarks.
    failNext = false
    const ok = await host.api('POST', 'telemetry/push')
    expect(ok.body).toMatchObject({
      pushed: true,
      batches: 1,
      status: {
        enabled: true,
        last_error: null,
        consecutive_failures: 0,
        watermarks: { last_call_id: 1, last_compaction_id: 0, last_stage_id: 0 },
      },
    })
    expect(sent.at(-1)).toMatchObject({
      url: 'https://superagent-console.fzerolong.workers.dev/api/ingest/push',
      auth: 'Bearer secret-token-123',
      body: {
        instance_id: 'superagent-mac-local',
        heartbeat: { status: 'online', repository: 'acme/widgets' },
      },
    })
    expect((sent.at(-1)!.body.token_calls as unknown[]).length).toBe(1)

    // 4. Subsequent push sends 0 duplicate calls (watermarks persisted in SQLite KV).
    const status = await host.api('GET', 'telemetry/status')
    expect(status.status).toBe(200)
    expect(status.body).toMatchObject({ enabled: true, watermarks: { last_call_id: 1 } })
    await host.api('POST', 'telemetry/push')
    expect((sent.at(-1)!.body.token_calls as unknown[]).length).toBe(0)
  } finally {
    vi.unstubAllGlobals()
  }
})

it('pushes automatically whenever a session or domain change occurs, even with idle heartbeat disabled (intervalMs = 0)', async () => {
  host = await startRuntime()
  const { runtime, ctx } = host
  const sent: Record<string, unknown>[] = []
  vi.stubGlobal('fetch', vi.fn(async (_input: string | URL | Request, init?: RequestInit) => {
    sent.push(JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>)
    return Response.json({ ok: true })
  }))
  try {
    const machine = runtime.machine as unknown as Record<string, { set(v: unknown): void }>
    machine.telemetryPushEnabled!.set(true)
    machine.telemetryPushUrl!.set('https://superagent-console.fzerolong.workers.dev/api/ingest/push')
    machine.telemetryPushIntervalMs!.set(0)

    const session = makeSession(runtime.masterId, { provider: 'ark', model: 'doubao-seed-2.0' })
    ctx.emit('session/event', session as never, {
      type: 'assistant/message', seq: 1, time: Date.now(),
      data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'auto push' }] }, stream: [], usage: { inputTokens: 50, outputTokens: 10, cacheReadTokens: 450 } },
    } as never)

    await vi.waitFor(() => { expect(sent).toHaveLength(1) }, { timeout: 3000 })
    expect((sent[0]!.token_calls as unknown[]).length).toBe(1)
    expect(runtime.telemetryPusher.status().watermarks.last_call_id).toBe(1)
  } finally {
    vi.unstubAllGlobals()
  }
})
