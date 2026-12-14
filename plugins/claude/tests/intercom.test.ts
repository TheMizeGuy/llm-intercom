// Tests for llm-intercom: pure helpers, bidirectional bridge lifecycle,
// priority delivery routing, /intercom and owner-only
// /intercom-policy commands, and Code Mode safety.

import type { Child, ChildPiece, On, PromptOrigin } from 'claude-code'
import { describe, expect, mock, test, type Engine, type MockClock } from 'claude-code/testing'

import {
  decideDeliveryAction,
  encodeBridgeCmd,
  extractClaimedIds,
  formatIdleNotice,
  formatInboxText,
  formatPeersText,
  formatSessionBanner,
  formatStatusText,
  formatToolResult,
  parseBridgeFrame,
  parseIntercomArgs,
  parsePolicyArgs,
  PLUGIN,
  sessionRef,
  splitNdjsonChunk,
} from '../hooks/lib/intercom'
import { register } from '../hooks/register'

const HOME = '/home/tester'
const SESSION = 'abcdef12-0000-4000-8000-000000000001'
const SESSION_REF = '21aebf'
const CWD = `${HOME}/workspace/app`
const T0 = Date.parse('2026-12-12T12:00:00Z')
const PRESENTATION = { isFullscreen: false, columns: 120 } as const

type BridgeQueue = {
  pieces: ChildPiece[]
  waiters: ((piece: ChildPiece) => void)[]
  push: (piece: ChildPiece) => void
  pushStdout: (obj: Record<string, unknown>) => void
  close: () => void
  read: () => Promise<ChildPiece>
}

function makeBridgeQueue(): BridgeQueue {
  const pieces: ChildPiece[] = []
  const waiters: ((piece: ChildPiece) => void)[] = []
  const push = (piece: ChildPiece): void => {
    const w = waiters.shift()
    if (w !== undefined) {
      w(piece)
    } else {
      pieces.push(piece)
    }
  }
  return {
    pieces,
    waiters,
    push,
    pushStdout: (obj) => push({ stream: 'stdout', text: `${JSON.stringify(obj)}\n` }),
    close: () => push({ exit: { code: 0, signal: null } }),
    read: () => {
      const next = pieces.shift()
      if (next !== undefined) return Promise.resolve(next)
      return new Promise<ChildPiece>((resolve) => {
        waiters.push(resolve)
      })
    },
  }
}

type World = {
  sessionId: string
  bridge: BridgeQueue
  bridgeQueues?: BridgeQueue[]
  openedArgvs: string[][]
  openedTokens: string[]
  sentCmds: Record<string, unknown>[]
  closedCount: number
  closedTokens: string[]
  registeredCommands: string[]
  submittedPrompts: string[]
  abortedTurns: string[]
  eventsOrder: string[]
  rpcHandler?: (op: string, payload: Record<string, unknown>, reqId: string) => Record<string, unknown> | undefined
  onPromptSubmit?: (text: string) => Promise<{ text: string } | { drop: string }> | { text: string } | { drop: string }
  onProcessOpen?: (argv: string[], tok: string) => Promise<void> | void
  onProcessSend?: (cmd: Record<string, unknown>) => void
  onTurnAbort?: () => Promise<void>
  closeAutoExitsBridge?: boolean
}

function createWorld(over: Partial<World> = {}): World {
  return {
    sessionId: SESSION,
    bridge: makeBridgeQueue(),
    openedArgvs: [],
    openedTokens: [],
    sentCmds: [],
    closedCount: 0,
    closedTokens: [],
    registeredCommands: [],
    submittedPrompts: [],
    abortedTurns: [],
    eventsOrder: [],
    closeAutoExitsBridge: true,
    ...over,
  }
}

async function drain(clock: MockClock, done?: () => boolean): Promise<void> {
  for (let i = 0; i < 10; i++) {
    await clock.settle()
    if (done === undefined || done()) return
  }
}

function wireStubs(on: On, w: World, env: Record<string, string> = {}): MockClock {
  const clock = mock.clock(on, { now: T0 })
  const queueByToken = new Map<string, BridgeQueue>()
  let openSeq = 0
  let queueSeq = 0
  const resolveQueue = (tok: string): BridgeQueue => {
    const existing = queueByToken.get(tok)
    if (existing !== undefined) return existing
    const q = w.bridgeQueues?.[queueSeq] ?? w.bridge
    queueSeq += 1
    queueByToken.set(tok, q)
    return q
  }
  on('session.start', ($, e) => ({ cwd: e.cwd }))
  on('session.end', ($, e) => {
    w.eventsOrder.push('session.end.next')
    return { sessionId: e.sessionId }
  })
  on('session.id', () => ({ value: w.sessionId }))
  on('session.cwd', () => ({ value: CWD }))
  on('session.model', () => ({ value: 'sonnet' }))
  on('settings.read', () => ({ value: { permissions: { defaultMode: 'auto' } } }))
  mock.env(on, { HOME, ...env })

  on('command.register', ($, e) => {
    w.registeredCommands.push(e.name)
    return { value: { command: e.name } }
  })

  on('process.hookEnv', () => ({ value: { CLAUDE_PID: '42424' } }))
  on('process.open', async ($, e) => {
    const idx = openSeq++
    const tok = `child-tok-${idx + 1}`
    w.openedArgvs.push([...e.argv])
    w.openedTokens.push(tok)
    if (w.onProcessOpen) {
      await w.onProcessOpen([...e.argv], tok)
    }
    return { value: { token: tok as unknown as Child, pid: 55555 + idx } }
  })
  on('process.read', async ($, e) => {
    const q = resolveQueue(String(e.token))
    return { value: await q.read() }
  })
  on('process.send', ($, e) => {
    const q = resolveQueue(String(e.token))
    for (const line of e.text.split('\n')) {
      const trimmed = line.trim()
      if (!trimmed) continue
      const parsed = JSON.parse(trimmed) as Record<string, unknown>
      w.onProcessSend?.(parsed)
      w.sentCmds.push(parsed)
      if (parsed.cmd === 'rpc' && typeof parsed.req_id === 'string' && typeof parsed.op === 'string') {
        const resp = w.rpcHandler?.(parsed.op, (parsed.payload as Record<string, unknown>) ?? {}, parsed.req_id)
        if (resp !== undefined) {
          q.pushStdout(resp)
        }
      }
    }
    return { value: undefined }
  })
  on('process.close', ($, e) => {
    const tok = String(e.token)
    w.closedCount += 1
    w.closedTokens.push(tok)
    w.eventsOrder.push('process.close')
    if (w.closeAutoExitsBridge !== false) {
      const q = resolveQueue(tok)
      q.close()
    }
    return { value: undefined }
  })

  on('prompt.submit', async ($, e) => {
    if (e.origin.kind === 'plugin') {
      w.submittedPrompts.push(e.text)
      if (w.onPromptSubmit) {
        const custom = await w.onPromptSubmit(e.text)
        if ('drop' in custom) {
          return custom
        }
        return { text: custom.text, context: e.context, origin: e.origin }
      }
    }
    return { text: e.text, context: e.context, origin: e.origin }
  })
  on('turn.start', ($, e) => ({ turnId: e.turnId }))
  on('turn.complete', ($, e) => ({ text: e.answer }))
  on('turn.abort', async ($, e) => {
    w.abortedTurns.push(e.turnId)
    if (w.onTurnAbort) await w.onTurnAbort()
    return { value: undefined }
  })
  on('ui.log', () => ({ value: undefined }))
  return clock
}

async function startSession($: Engine, isInteractive = true): Promise<void> {
  await $.session.start({ surface: isInteractive ? 'terminal' : null, isInteractive, cwd: CWD })
}

async function endSession($: Engine, reason: 'other' | 'clear' | 'resume' = 'other', sessionId = SESSION): Promise<void> {
  await $.session.end({ sessionId, reason, resume: { id: sessionId } })
}

async function runIntercom($: Engine, args: string, origin: PromptOrigin = { kind: 'composer' }) {
  return $.command.run({ command: 'intercom', args, origin, presentation: PRESENTATION })
}

async function runPolicy($: Engine, args: string, origin: PromptOrigin = { kind: 'composer' }) {
  return $.command.run({ command: 'intercom-policy', args, origin, presentation: PRESENTATION })
}

// ---------------------------------------------------------------------------
// Pure helper tests

describe('pure intercom helpers', () => {
  test('NDJSON splitter handles multi-line chunks, split lines, and malformed frames', () => {
    const first = splitNdjsonChunk('', '{"event":"badge","peers":2,"unread":1}\n{"event":"ready",')
    expect(first.lines).toEqual(['{"event":"badge","peers":2,"unread":1}'])
    expect(first.rest).toBe('{"event":"ready",')

    const second = splitNdjsonChunk(first.rest, '"session":{"ref":"21aebf"}}\n\nnot-json\n')
    expect(second.lines).toEqual(['{"event":"ready","session":{"ref":"21aebf"}}', 'not-json'])
    expect(second.rest).toBe('')

    expect(parseBridgeFrame(first.lines[0] ?? '')).toEqual({ event: 'badge', peers: 2, unread: 1 })
    expect(parseBridgeFrame(second.lines[0] ?? '')).toEqual({ event: 'ready', session: { ref: '21aebf' } })
    expect(parseBridgeFrame('{"event":"replaced"}')).toEqual({ event: 'replaced' })
    expect(parseBridgeFrame('not-json')).toBeUndefined()
    expect(parseBridgeFrame('{"event":"deliver"}')).toBeUndefined()
    expect(parseBridgeFrame('{"event":"rpc_result","ok":true}')).toBeUndefined()

    expect(encodeBridgeCmd({ cmd: 'human_turn' })).toBe('{"cmd":"human_turn"}\n')
  })

  test('a full broker frame fits inside the bridge envelope while oversized lines are discarded', () => {
    const result = { id: 'r', ok: true, formatted_block: '' }
    result.formatted_block = 'x'.repeat(1024 * 1024 - JSON.stringify(result).length - 1)
    const line = JSON.stringify({ event: 'rpc_result', req_id: 'r_123', ok: true, result })
    const chunk = splitNdjsonChunk('', line)
    expect(splitNdjsonChunk(chunk.rest, '\n').lines[0]?.length).toBe(line.length)
    expect(splitNdjsonChunk('', line + 'x'.repeat(2048)).rest).toBe('')
  })

  test('decideDeliveryAction routes all (isBusy, priority) combinations', () => {
    expect(decideDeliveryAction(false, 'now')).toBe('claim_and_submit')
    expect(decideDeliveryAction(false, 'next')).toBe('claim_and_submit')
    expect(decideDeliveryAction(false, 'later')).toBe('claim_and_submit')
    expect(decideDeliveryAction(true, 'now')).toBe('abort_and_submit')
    expect(decideDeliveryAction(true, 'next')).toBe('defer_to_post_tool')
    expect(decideDeliveryAction(true, 'later')).toBe('defer_to_turn_end')
  })

  test('peer and unread counts remain usable without an interactive surface', () => {
    for (const [peers, unread] of [[0, 0], [3, 0], [0, 2], [4, 1]] as const) {
      const frame = parseBridgeFrame(JSON.stringify({ event: 'badge', peers, unread }))
      expect(frame).toEqual({ event: 'badge', peers, unread })
      const summary = formatStatusText({
        sessionId: SESSION, sessionRef: SESSION_REF, bridgeState: 'connected',
        inboundPolicy: 'allow', peersCount: peers, unreadCount: unread,
      })
      expect(summary).toContain(`peers=${peers}, unread=${unread}`)
    }
    expect(parseBridgeFrame('{"event":"badge","peers":-1,"unread":"bad"}')).toEqual({
      event: 'badge', peers: 0, unread: 0,
    })
  })

  test('command argument parsers handle valid and invalid arguments', () => {
    expect(parseIntercomArgs('')).toEqual({ verb: 'status' })
    expect(parseIntercomArgs('  status  ')).toEqual({ verb: 'status' })
    expect(parseIntercomArgs('peers')).toEqual({ verb: 'peers' })
    expect(parseIntercomArgs('list')).toEqual({ verb: 'peers' })
    expect(parseIntercomArgs('inbox')).toEqual({ verb: 'inbox' })
    expect(parseIntercomArgs('help')).toEqual({ verb: 'help' })
    expect(parseIntercomArgs('bad arg')).toEqual({ verb: 'bad', raw: 'bad arg' })

    expect(parsePolicyArgs('')).toEqual({ verb: 'status' })
    expect(parsePolicyArgs('status')).toEqual({ verb: 'status' })
    expect(parsePolicyArgs('allow')).toEqual({ verb: 'set', policy: 'allow' })
    expect(parsePolicyArgs('HOLD')).toEqual({ verb: 'set', policy: 'hold' })
    expect(parsePolicyArgs('refuse')).toEqual({ verb: 'set', policy: 'refuse' })
    expect(parsePolicyArgs('drop')).toEqual({ verb: 'bad', raw: 'drop' })
    expect(parsePolicyArgs('allow extra')).toEqual({ verb: 'bad', raw: 'allow extra' })
  })

  test('sessionRef matches Python protocol.session_ref SHA-256 prefix', () => {
    expect(sessionRef('')).toBe('e3b0c4')
    expect(sessionRef('sess-123')).toBe('c8d9cf')
    expect(sessionRef(SESSION)).toBe(SESSION_REF)
    expect(formatSessionBanner(SESSION)).toBe(`[intercom] session=${SESSION} ref=${SESSION_REF} harness=claude`)
    expect(formatSessionBanner(SESSION, SESSION_REF, 'PrivateAlpha', 'tok_abc123')).toBe(
      `[intercom] session=${SESSION} ref=${SESSION_REF} harness=claude fence=PrivateAlpha token=tok_abc123`,
    )
    expect(extractClaimedIds({ messages: [{ message_id: 'm1' }, { message_id: 'm2' }] })).toEqual(['m1', 'm2'])
    expect(extractClaimedIds({}, 'fallback_1')).toEqual(['fallback_1'])
  })

  test('formatters emit plain, structured output without redundant plugin prefix', () => {
    const notice = formatIdleNotice({
      event: 'peer_idle_notice',
      target_session: 'sess-123',
      target_name: 'worker',
      target_harness: 'codex',
      orig_msg_id: 'm_1',
    })
    expect(notice).toBe(
      '<peer-idle-notice peer="worker [c8d9cf]" harness="codex" session="sess-123" orig-msg-id="m_1">Peer worker [c8d9cf] (codex) is now idle.</peer-idle-notice>',
    )
    const statusLine = formatStatusText({
      sessionId: SESSION,
      sessionRef: SESSION_REF,
      bridgeState: 'connected',
      inboundPolicy: 'allow',
      peersCount: 1,
      unreadCount: 0,
    })
    expect(statusLine).toBe('bridge=connected, session=abcdef12-000 [21aebf], policy=allow, peers=1, unread=0')
    expect(statusLine.startsWith(`${PLUGIN}:`)).toBe(false)
    expect(formatPeersText([], SESSION)).toBe('no other active peers.')
    expect(formatInboxText([])).toBe('inbox empty.')
    expect(formatToolResult('send', false, undefined, 'boom')).toBe('llm-intercom [send] error: boom')
  })
})

// ---------------------------------------------------------------------------
// Commands and owner-only hatch

describe('slash commands', () => {
  test('/intercom answers any origin without a model turn, sets isTextDisplayOnly, and omits redundant plugin prefix', async ($, on) => {
    const w = createWorld({
      rpcHandler: (op, _payload, reqId) => {
        if (op === 'list_peers') {
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              peers: [
                { session_id: SESSION, name: 'self', harness: 'claude', status: 'idle' },
                { session_id: 'sess-123', name: 'codex-api', harness: 'codex', status: 'busy', model: 'opus', repo_root: CWD, git_branch: 'main' },
              ],
            },
          }
        }
        if (op === 'peek_inbox') {
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              messages: [{ message_id: 'm_1', priority: 'next', state: 'queued', from_name: 'codex-api', from_harness: 'codex', summary: 'tests pass' }],
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)

    // Even before ready arrives, /intercom answers cleanly after the bounded 400ms wait.
    const pendingBeforeReady = runIntercom($, '', { kind: 'sdk' })
    await clock.advance(400)
    const beforeRes = await pendingBeforeReady
    expect(beforeRes.text).toMatch(/^bridge=starting/)
    expect(beforeRes.text?.startsWith(`${PLUGIN}:`)).toBe(false)
    expect(beforeRes.isTextDisplayOnly).toBe(true)

    // Once bridge emits ready, /intercom answers any origin immediately with live peers and inbox.
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION, ref: SESSION_REF, inbound_policy: 'allow' } })
    await drain(clock)

    const origins: PromptOrigin[] = [
      { kind: 'composer' },
      { kind: 'sdk' },
      { kind: 'bridge' },
      { kind: 'plugin', name: 'canary' },
    ]
    for (const origin of origins) {
      const res = await runIntercom($, '', origin)
      expect(res.text).toMatch(/^bridge=connected/)
      expect(res.text?.startsWith(`${PLUGIN}:`)).toBe(false)
      expect(res.isTextDisplayOnly).toBe(true)
    }

    const status = await runIntercom($, 'status', { kind: 'sdk' })
    expect(status.text).toMatch(/^bridge=connected/)
    expect(status.text).toContain('codex-api [c8d9cf]')
    expect(status.isTextDisplayOnly).toBe(true)

    const peers = await runIntercom($, 'peers', { kind: 'plugin', name: 'x' })
    expect(peers.text).toMatch(/^1 active peer:/)
    expect(peers.text).toContain('loc=app@main')
    expect(peers.isTextDisplayOnly).toBe(true)

    const inbox = await runIntercom($, 'inbox', { kind: 'composer' })
    expect(inbox.text).toMatch(/^1 pending message:/)
    expect(inbox.text).toContain('m_1 [next/queued]')
    expect(inbox.isTextDisplayOnly).toBe(true)

    const help = await runIntercom($, 'help', { kind: 'sdk' })
    expect(help.text).toMatch(/^usage:/)
    expect(help.isTextDisplayOnly).toBe(true)

    const bad = await runIntercom($, 'unknown-subcommand', { kind: 'sdk' })
    expect(bad.text).toMatch(/^unknown arguments/)
    expect(bad.exitCode).toBe(2)
    expect(bad.isTextDisplayOnly).toBe(true)

    await endSession($)
  })

  test('/intercom-policy awaits broker confirmation, refuses non-composer origins, and refuses local mutation on disconnect or RPC failure', async ($, on) => {
    let rejectPolicyRpc = false
    const policyRpcPayloads: Record<string, unknown>[] = []
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'presence') {
          policyRpcPayloads.push(payload)
          if (rejectPolicyRpc) {
            return {
              event: 'rpc_result',
              req_id: reqId,
              ok: false,
              code: 'E_OWNER_ONLY',
              error: 'policy change rejected by broker',
            }
          }
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              session: {
                session_id: SESSION,
                inbound_policy: payload.inbound_policy,
              },
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)

    const nonComposer: PromptOrigin[] = [
      { kind: 'plugin', name: 'rogue' },
      { kind: 'sdk' },
      { kind: 'bridge' },
      { kind: 'peer' } as PromptOrigin,
      { kind: 'task-notification' },
    ]
    for (const origin of nonComposer) {
      for (const arg of ['allow', 'hold', 'refuse', '']) {
        const res = await runPolicy($, arg, origin)
        expect(res.exitCode).toBe(1)
        expect(res.isTextDisplayOnly).toBe(true)
        expect(res.text?.startsWith(`${PLUGIN}:`)).toBe(false)
        expect(res.text).toContain('owner-only')
        expect(res.text).toContain(`"${origin.kind}"`)
      }
    }
    expect(policyRpcPayloads).toEqual([])

    // Before bridge emits ready (bridgeState === 'starting'), /intercom-policy fails cleanly without mutating policy
    const pendingBeforeReady = runPolicy($, 'hold', { kind: 'composer' })
    await clock.advance(400)
    const beforeReadyRes = await pendingBeforeReady
    expect(beforeReadyRes.exitCode).toBe(1)
    expect(beforeReadyRes.isTextDisplayOnly).toBe(true)
    expect(beforeReadyRes.text).toContain('bridge is starting')
    expect(beforeReadyRes.text).toContain('Policy remains allow')
    expect((await runPolicy($, '', { kind: 'composer' })).text).toContain('inbound policy is allow')

    // Bring bridge online
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION, ref: SESSION_REF, inbound_policy: 'allow' } })
    await drain(clock)

    const setHold = await runPolicy($, 'hold', { kind: 'composer' })
    expect(setHold.exitCode).toBeUndefined()
    expect(setHold.isTextDisplayOnly).toBe(true)
    expect(setHold.text).toBe('inbound policy set to hold.')
    expect(policyRpcPayloads.at(-1)).toEqual({
      session_id: SESSION,
      inbound_policy: 'hold',
      owner_origin: 'composer',
    })
    expect(w.sentCmds.at(-1)).toMatchObject({
      cmd: 'rpc',
      op: 'presence',
      timeout: 4,
      payload: { session_id: SESSION, inbound_policy: 'hold', owner_origin: 'composer' },
    })

    // Broker rejection must return exitCode 1 and refuse local policy mutation!
    rejectPolicyRpc = true
    const rejectedRefuse = await runPolicy($, 'refuse', { kind: 'composer' })
    expect(rejectedRefuse.exitCode).toBe(1)
    expect(rejectedRefuse.isTextDisplayOnly).toBe(true)
    expect(rejectedRefuse.text).toContain('policy change rejected by broker')
    expect(rejectedRefuse.text).toContain('Policy remains hold')
    expect((await runPolicy($, '', { kind: 'composer' })).text).toContain('inbound policy is hold')

    // Re-enable broker acceptance and confirm normal transitions still work
    rejectPolicyRpc = false
    const setRefuse = await runPolicy($, 'refuse', { kind: 'composer' })
    expect(setRefuse.exitCode).toBeUndefined()
    expect(setRefuse.isTextDisplayOnly).toBe(true)
    expect(setRefuse.text).toBe('inbound policy set to refuse.')

    const setAllow = await runPolicy($, 'allow', { kind: 'composer' })
    expect(setAllow.exitCode).toBeUndefined()
    expect(setAllow.isTextDisplayOnly).toBe(true)
    expect(setAllow.text).toBe('inbound policy set to allow.')

    const query = await runPolicy($, '', { kind: 'composer' })
    expect(query.isTextDisplayOnly).toBe(true)
    expect(query.text).toContain('inbound policy is allow')
    expect(query.text?.startsWith(`${PLUGIN}:`)).toBe(false)

    const bad = await runPolicy($, 'bogus', { kind: 'composer' })
    expect(bad.exitCode).toBe(2)
    expect(bad.isTextDisplayOnly).toBe(true)
    expect(bad.text).toContain('unknown policy "bogus"')
    expect(bad.text?.startsWith(`${PLUGIN}:`)).toBe(false)

    await endSession($)
  })
})

// ---------------------------------------------------------------------------
// Bridge lifecycle, delivery routing, presence, and human_turn

describe('bridge lifecycle and delivery routing', () => {
  test('a composer turn during process.open resets the loop breaker once', async ($, on) => {
    let release: (() => void) | undefined
    const w = createWorld({
      onProcessOpen: () => new Promise<void>((resolve) => { release = resolve }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => release !== undefined)
    await $.prompt.submit({ text: 'hello', wait: false, origin: { kind: 'composer' } } as never)
    release?.()
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock, () => w.sentCmds.some((c) => c.cmd === 'human_turn'))
    expect(w.sentCmds.filter((c) => c.cmd === 'human_turn').length).toBe(1)
    await endSession($)
  })

  test('a failed human_turn write is retried on the next bridge for this session', async ($, on) => {
    let attempts = 0
    const w = createWorld({
      onProcessSend: (cmd) => {
        if (cmd.cmd === 'human_turn' && ++attempts === 1) throw new Error('closed pipe')
      },
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock)
    await $.prompt.submit({ text: 'hello', wait: false, origin: { kind: 'composer' } } as never)
    await drain(clock, () => attempts === 1)
    w.bridge.close()
    await drain(clock)
    await clock.advance(1_000)
    await drain(clock, () => attempts === 2)
    expect(attempts).toBe(2)
    expect(w.sentCmds.filter((c) => c.cmd === 'human_turn').length).toBe(1)
    await endSession($)
  })

  test('cancel while aborting returns the claim without submitting the withdrawn body', async ($, on) => {
    let release: (() => void) | undefined
    const w = createWorld({
      onTurnAbort: () => new Promise<void>((resolve) => { release = resolve }),
      rpcHandler: (op, _payload, id) => ({
        event: 'rpc_result', req_id: id, ok: true,
        result: op === 'claim_inbox'
          ? { count: 1, messages: [{ message_id: 'urgent' }], formatted_block: 'withdrawn' }
          : { rolled_back: 0 },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await $.turn.start({ text: 'work', turnId: 't-urgent' })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'urgent', priority: 'now' } })
    await drain(clock, () => release !== undefined)
    w.bridge.pushStdout({ event: 'message_control', action: 'cancel', message_id: 'urgent' })
    await drain(clock)
    release?.()
    await drain(clock, () => w.sentCmds.some((c) => c.op === 'rollback_claim'))
    expect(w.abortedTurns).toEqual(['t-urgent'])
    expect(w.sentCmds.find((c) => c.op === 'rollback_claim')?.payload).toMatchObject({
      session_id: SESSION, message_ids: ['urgent'], expected_claimer: 'claude-mod-now',
    })
    expect(w.submittedPrompts).toEqual([])
    await $.turn.complete({ answer: '', durationMs: 1, isAborted: true, turnId: 't-urgent', reason: 'aborted' })
    await drain(clock, () => w.sentCmds.some((c) => c.status === 'idle'))
    expect(w.sentCmds.some((c) => c.status === 'idle')).toBe(true)
    await endSession($)
  })

  test('a prompt dropped after replacement releases its claim through the original session', async ($, on) => {
    let drop: ((value: { drop: string }) => void) | undefined
    const w = createWorld({
      onPromptSubmit: () => new Promise<{ drop: string }>((resolve) => { drop = resolve }),
      rpcHandler: (op, _payload, id) => ({
        event: 'rpc_result', req_id: id, ok: true,
        result: op === 'claim_inbox'
          ? { count: 1, messages: [{ message_id: 'stale' }], formatted_block: 'message' }
          : { rolled_back: 1 },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'stale', priority: 'next' } })
    await drain(clock, () => drop !== undefined)
    w.bridge.pushStdout({ event: 'replaced' })
    await drain(clock)
    drop?.({ drop: 'closed' })
    await drain(clock, () => w.sentCmds.some((cmd) => cmd.op === 'rollback_claim'))
    expect(w.openedArgvs[1]).toContain('--rollback-only')
    expect(w.sentCmds.find((cmd) => cmd.op === 'rollback_claim')?.payload).toMatchObject({
      session_id: SESSION, message_ids: ['stale'], expected_claimer: 'claude-mod-idle',
    })
    await endSession($)
  })

  test('a late claim rolls back once and an unrelated late result cannot release mail', async ($, on) => {
    const w = createWorld({
      rpcHandler: (op, _payload, reqId) => op === 'rollback_claim'
        ? { event: 'rpc_result', req_id: reqId, ok: true, result: { rolled_back: 1 } }
        : undefined,
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'late', priority: 'next' } })
    await drain(clock, () => w.sentCmds.some((c) => c.op === 'claim_inbox'))
    const reqId = w.sentCmds.find((c) => c.op === 'claim_inbox')?.req_id
    await clock.advance(5_001)
    const late = {
      event: 'rpc_result', req_id: reqId, ok: true,
      result: { count: 1, messages: [{ message_id: 'late' }], formatted_block: 'late' },
    }
    w.bridge.pushStdout({ ...late, req_id: 'other' })
    w.bridge.pushStdout(late)
    w.bridge.pushStdout(late)
    await drain(clock)
    const rollbacks = w.sentCmds.filter((c) => c.op === 'rollback_claim')
    expect(rollbacks.length).toBe(1)
    expect(rollbacks[0]?.payload).toMatchObject({
      session_id: SESSION, message_ids: ['late'], expected_claimer: 'claude-mod-idle',
    })
    expect(w.submittedPrompts).toEqual([])
    await endSession($)
  })

  test('bridge replacement during abort returns the claim over a separate connection', async ($, on) => {
    let release: (() => void) | undefined
    const w = createWorld({
      onTurnAbort: () => new Promise<void>((resolve) => { release = resolve }),
      rpcHandler: (op, _payload, id) => ({
        event: 'rpc_result', req_id: id, ok: true,
        result: op === 'claim_inbox'
          ? { count: 1, messages: [{ message_id: 'old' }], formatted_block: 'old' }
          : { rolled_back: 1 },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await $.turn.start({ text: 'work', turnId: 't1' })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'old', priority: 'now' } })
    await drain(clock, () => release !== undefined)
    w.bridge.pushStdout({ event: 'replaced' })
    await drain(clock, () => w.sentCmds.some((cmd) => cmd.op === 'rollback_claim'))
    release?.()
    await drain(clock)
    expect(w.openedArgvs[1]).toContain('--rollback-only')
    expect(w.sentCmds.find((cmd) => cmd.op === 'rollback_claim')?.payload).toMatchObject({
      session_id: SESSION, message_ids: ['old'], expected_claimer: 'claude-mod-now',
    })
    expect(w.submittedPrompts).toEqual([])
    await endSession($)
  })

  test('rotating during an abort rolls back the old claim and does not replay policy or queued work', async ($, on) => {
    let releaseAbort: (() => void) | undefined
    const oldBridge = makeBridgeQueue()
    const newBridge = makeBridgeQueue()
    const w = createWorld({
      bridgeQueues: [oldBridge, newBridge],
      onTurnAbort: () => new Promise<void>((resolve) => { releaseAbort = resolve }),
      rpcHandler: (op, _payload, reqId) => ({
        event: 'rpc_result', req_id: reqId, ok: true,
        result: op === 'claim_inbox'
          ? { count: 1, messages: [{ message_id: 'old' }], formatted_block: 'old session' }
          : { rolled_back: 1 },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    oldBridge.pushStdout({ event: 'ready', session: { session_id: SESSION, inbound_policy: 'hold' } })
    await $.turn.start({ text: 'work', turnId: 'old-turn' })
    oldBridge.pushStdout({ event: 'deliver', message: { message_id: 'old', priority: 'now' } })
    oldBridge.pushStdout({ event: 'deliver', message: { message_id: 'queued', priority: 'now' } })
    await drain(clock, () => releaseAbort !== undefined)
    expect(w.abortedTurns).toEqual(['old-turn'])
    w.sessionId = 'new-session'
    await endSession($, 'clear', SESSION)
    await clock.advance(50)
    await drain(clock, () => w.openedArgvs.length === 2)
    newBridge.pushStdout({ event: 'ready', session: { session_id: w.sessionId } })
    releaseAbort?.()
    await drain(clock)
    expect(w.sentCmds.find((c) => c.op === 'rollback_claim')?.payload).toMatchObject({
      session_id: SESSION, message_ids: ['old'], expected_claimer: 'claude-mod-now',
    })
    expect(w.sentCmds.filter((c) => c.op === 'claim_inbox').length).toBe(1)
    expect(w.sentCmds.some((c) => c.cmd === 'presence' && c.inbound_policy !== undefined)).toBe(false)
    expect((await runPolicy($, '')).text).toContain('inbound policy is allow')
    expect(w.submittedPrompts).toEqual([])
    await endSession($, 'other', w.sessionId)
  })

  test('a failed bridge open retries and socket loss suspends policy operations until ready', async ($, on) => {
    let first = true
    const w = createWorld({
      onProcessOpen: () => {
        if (first) {
          first = false
          throw new Error('open failed')
        }
      },
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock)
    await clock.advance(1_000)
    await drain(clock, () => w.openedArgvs.length === 2)
    expect(w.openedArgvs.length).toBe(2)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    w.bridge.pushStdout({ event: 'offline' })
    await drain(clock)
    expect((await runPolicy($, 'hold')).text).toContain('bridge is disconnected')
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION, inbound_policy: 'refuse' } })
    await drain(clock)
    expect((await runPolicy($, '')).text).toContain('inbound policy is refuse')
    await endSession($)
  })

  test('session.start launches the installed bridge and /intercom reports its counts', async ($, on) => {
    const w = createWorld({
      rpcHandler: (_op, _payload, reqId) => ({
        event: 'rpc_result', req_id: reqId, ok: false, code: 'E_BRIDGE_BUSY',
      }),
    })
    const clock = wireStubs(on, w)

    await startSession($, true)
    await drain(clock, () => w.openedArgvs.length === 1)

    expect(w.registeredCommands).toEqual(['intercom', 'intercom-policy'])
    expect(w.openedArgvs[0]).toEqual([
      'python3',
      '-B',
      `${HOME}/.local/share/llm-intercom/intercom/claude_bridge.py`,
      '--session-id',
      SESSION,
      '--cwd',
      CWD,
      '--parent-pid',
      '42424',
      '--model',
      'sonnet',
      '--permission-mode',
      'auto',
    ])

    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION, ref: SESSION_REF, inbound_policy: 'allow' } })
    for (const [peers, unread] of [[2, 0], [2, 3], [0, 0], [1, 1]] as const) {
      w.bridge.pushStdout({ event: 'badge', peers, unread })
      await drain(clock)
      const status = await runIntercom($, 'status')
      expect(status.text).toContain(`peers=${peers}, unread=${unread}`)
    }

    await endSession($)
    expect(w.sentCmds.some((c) => c.cmd === 'shutdown')).toBe(true)
    expect(w.closedCount).toBe(1)
  })

  test('a checkout path and custom socket are passed as separate arguments', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w, {
      LLM_INTERCOM_HOME: '/project with spaces/intercom',
      LLM_INTERCOM_SOCKET: '/tmp/socket directory/broker.sock',
    })
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    expect(w.openedArgvs[0]?.slice(0, 3)).toEqual(['python3', '-B', '/project with spaces/intercom/claude_bridge.py'])
    expect(w.openedArgvs[0]?.slice(-2)).toEqual(['--socket', '/tmp/socket directory/broker.sock'])
    await endSession($)
  })

  test('an explicit bridge path overrides the module path', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w, {
      LLM_INTERCOM_HOME: '/modules',
      LLM_INTERCOM_BRIDGE_PATH: '~/my bridge.py',
    })
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    expect(w.openedArgvs[0]?.[2]).toBe(`${HOME}/my bridge.py`)
    await endSession($)
  })

  test('idle deliver claims message via RPC and wakes via $.prompt.submit; no_wake stays quiet', async ($, on) => {
    const claimedPayloads: Record<string, unknown>[] = []
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          claimedPayloads.push(payload)
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: 'm_idle' }],
              formatted_block: '<cross-session-message message-id="m_idle">ping</cross-session-message>',
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })

    // no_wake while idle must not wake
    w.bridge.pushStdout({
      event: 'deliver',
      message: { message_id: 'm_quiet', priority: 'next', no_wake: true },
    })
    await drain(clock)
    expect(claimedPayloads).toEqual([])
    expect(w.submittedPrompts).toEqual([])

    // Normal deliver while idle claims and wakes immediately
    w.bridge.pushStdout({
      event: 'deliver',
      message: { message_id: 'm_idle', priority: 'next', no_wake: false },
    })
    await drain(clock, () => w.submittedPrompts.length === 1)

    expect(claimedPayloads).toEqual([
      {
        session_id: SESSION,
        priorities: ['now', 'next', 'later'],
        claimer: 'claude-mod-idle',
        max_count: 1,
        format_mode: 'idle',
        message_ids: ['m_idle'],
      },
    ])
    expect(w.submittedPrompts).toEqual(['<cross-session-message message-id="m_idle">ping</cross-session-message>'])

    await endSession($)
  })

  test('busy + priority=now claims, aborts active turn, and submits prompt', async ($, on) => {
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          expect(payload.claimer).toBe('claude-mod-now')
          expect(payload.format_mode).toBe('busy')
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: 'm_urgent' }],
              formatted_block: '<cross-session-message message-id="m_urgent" priority="now">STOP</cross-session-message>',
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })

    await $.turn.start({ text: 'work', turnId: 'turn-42' })
    await drain(clock, () => w.sentCmds.some((c) => c.cmd === 'presence' && c.status === 'busy'))

    w.bridge.pushStdout({
      event: 'deliver',
      message: { message_id: 'm_urgent', priority: 'now' },
    })
    await drain(clock, () => w.submittedPrompts.length === 1)

    expect(w.abortedTurns).toEqual(['turn-42'])
    expect(w.submittedPrompts).toEqual([
      '<cross-session-message message-id="m_urgent" priority="now">STOP</cross-session-message>',
    ])

    await endSession($)
  })

  test('a dropped replacement restores idle even if the aborted turn already completed', async ($, on) => {
    let drop: ((result: { drop: string }) => void) | undefined
    const w = createWorld({
      onPromptSubmit: () => new Promise<{ drop: string }>((resolve) => { drop = resolve }),
      rpcHandler: (op, _payload, id) => ({
        event: 'rpc_result', req_id: id, ok: true,
        result: op === 'claim_inbox'
          ? { count: 1, messages: [{ message_id: 'urgent' }], formatted_block: 'urgent' }
          : { rolled_back: 1 },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await $.turn.start({ text: 'work', turnId: 'original' })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'urgent', priority: 'now' } })
    await drain(clock, () => drop !== undefined)
    await $.turn.complete({ answer: '', durationMs: 1, isAborted: true, turnId: 'original', reason: 'aborted' })
    await drain(clock)
    expect(w.sentCmds.some((c) => c.status === 'idle')).toBe(false)
    drop?.({ drop: 'cancelled' })
    await drain(clock, () => w.sentCmds.some((c) => c.status === 'idle'))
    expect(w.sentCmds.filter((c) => c.status === 'idle').length).toBe(1)
    expect(w.sentCmds.find((c) => c.op === 'rollback_claim')?.payload).toMatchObject({ message_ids: ['urgent'] })
    await endSession($)
  })

  test('a quiet message and its unread badge cannot start a turn on completion', async ($, on) => {
    const w = createWorld({
      rpcHandler: (_op, payload, id) => ({
        event: 'rpc_result', req_id: id, ok: true,
        result: payload.wake_only
          ? { count: 0, messages: [] }
          : { count: 1, messages: [{ message_id: 'quiet' }], formatted_block: 'quiet' },
      }),
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await $.turn.start({ text: 'work', turnId: 'current' })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'quiet', priority: 'now', no_wake: true } })
    w.bridge.pushStdout({ event: 'badge', peers: 1, unread: 1 })
    await drain(clock)
    await $.turn.complete({ answer: '', durationMs: 1, isAborted: false, turnId: 'current', reason: 'answer' })
    await drain(clock, () => w.sentCmds.some((c) => c.op === 'claim_inbox'))
    expect(w.sentCmds.find((c) => c.op === 'claim_inbox')?.payload).toMatchObject({ wake_only: true })
    expect(w.abortedTurns).toEqual([])
    expect(w.submittedPrompts).toEqual([])
    await endSession($)
  })

  test('a deferred claim continues across partial pages without another badge', async ($, on) => {
    let pages = 0
    const w = createWorld({
      rpcHandler: (_op, _payload, id) => {
        const messageId = 'p' + String(++pages)
        return {
          event: 'rpc_result', req_id: id, ok: true,
          result: pages <= 2
            ? { count: 1, messages: [{ message_id: messageId }], formatted_block: messageId }
            : { count: 0, messages: [] },
        }
      },
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    for (const turnId of ['first', 'second', 'third']) {
      await $.turn.start({ text: 'work', turnId })
      if (turnId === 'first') {
        w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'p1', priority: 'later' } })
        await drain(clock)
      }
      await $.turn.complete({ answer: '', durationMs: 1, isAborted: false, turnId, reason: 'answer' })
      await drain(clock)
    }
    expect(w.submittedPrompts).toEqual(['p1', 'p2'])
    expect(pages).toBe(3)
    await endSession($)
  })

  test('deferred updates from many peers continue beyond twelve consecutive turns', async ($, on) => {
    let claims = 0
    const w = createWorld({
      rpcHandler: (_op, _payload, id) => {
        const messageId = `message-${++claims}`
        return {
          event: 'rpc_result', req_id: id, ok: true,
          result: { count: 1, messages: [{ message_id: messageId }], formatted_block: messageId },
        }
      },
    })
    const clock = wireStubs(on, w)
    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    for (let i = 1; i <= 17; i++) {
      const turnId = `turn-${i}`
      await $.turn.start({ text: 'work', turnId })
      w.bridge.pushStdout({
        event: 'deliver', message: { from_session: `peer-${i}`, message_id: `message-${i}`, priority: 'later' },
      })
      await drain(clock)
      await $.turn.complete({ answer: 'done', durationMs: 1, isAborted: false, turnId, reason: 'answer' })
      await drain(clock, () => w.submittedPrompts.length === i)
      expect(w.submittedPrompts[i - 1]).toBe(`message-${i}`)
    }
    await endSession($)
  })

  test('busy + next/later defers mid-turn and drains on turn.complete; subagent turns are ignored', async ($, on) => {
    const claims: string[] = []
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          claims.push(String(payload.claimer))
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: 'm_later' }],
              formatted_block: '<cross-session-message message-id="m_later" priority="later">fyi</cross-session-message>',
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock)

    // Subagent turn.start/turn.complete must not flip main-loop busy state or send presence
    await $.turn.start({ text: 'sub', turnId: 'sub-1', agentId: 'agent-7' })
    await $.turn.complete({ answer: 'done', durationMs: 10, isAborted: false, turnId: 'sub-1', agentId: 'agent-7', reason: 'answer' })
    await drain(clock)
    expect(w.sentCmds.filter((c) => c.cmd === 'presence')).toEqual([])

    // Main-loop turn starts
    await $.turn.start({ text: 'main', turnId: 'turn-main' })
    await drain(clock, () => w.sentCmds.some((c) => c.cmd === 'presence' && c.status === 'busy'))

    // next and later while busy must NOT abort or claim immediately
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_next', priority: 'next' } })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_later', priority: 'later' } })
    w.bridge.pushStdout({
      event: 'peer_idle_notice',
      target_session: 'sess-123',
      target_name: 'codex-1',
      target_harness: 'codex',
    })
    await drain(clock)
    expect(w.abortedTurns).toEqual([])
    expect(claims).toEqual([])
    expect(w.submittedPrompts).toEqual([])

    // When main-loop turn completes, presence=idle + drain + queued idle notice fire
    await $.turn.complete({ answer: 'finished', durationMs: 25, isAborted: false, turnId: 'turn-main', reason: 'answer' })
    await drain(clock, () => w.submittedPrompts.length === 1)

    expect(w.sentCmds.some((c) => c.cmd === 'presence' && c.status === 'idle')).toBe(true)
    expect(claims).toEqual(['claude-mod-turn-end'])
    expect(w.submittedPrompts[0]).toContain('<cross-session-message message-id="m_later" priority="later">fyi</cross-session-message>')
    expect(w.submittedPrompts[0]).toContain('<peer-idle-notice peer="codex-1 [c8d9cf]"')

    await endSession($)
  })

  test('composer prompt.submit notifies human_turn and attaches session banner once; non-composer does not notify human_turn', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)

    const first = await $.prompt.submit({
      text: 'hello',
      wait: false,
      origin: { kind: 'composer' },
    } as never)
    await drain(clock, () => w.sentCmds.some((c) => c.cmd === 'human_turn'))
    expect(first.context).toEqual([`[intercom] session=${SESSION} ref=${SESSION_REF} harness=claude`])
    expect(w.sentCmds.filter((c) => c.cmd === 'human_turn').length).toBe(1)

    // Second composer prompt resets human_turn again but does not re-attach the banner.
    const second = await $.prompt.submit({
      text: 'follow up',
      wait: false,
      origin: { kind: 'composer' },
    } as never)
    await drain(clock, () => w.sentCmds.filter((c) => c.cmd === 'human_turn').length === 2)
    expect(second.context).toBeUndefined()

    // Non-composer origin must not trigger human_turn.
    await $.prompt.submit({
      text: 'peer wake',
      wait: false,
      origin: { kind: 'plugin', name: 'other' },
    } as never)
    await drain(clock)
    expect(w.sentCmds.filter((c) => c.cmd === 'human_turn').length).toBe(2)

    await endSession($)
  })

  test('peer_idle_notice while idle wakes immediately via $.prompt.submit', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })

    w.bridge.pushStdout({
      event: 'peer_idle_notice',
      target_session: 'sess-123',
      target_name: 'agy-reviewer',
      target_harness: 'agy',
      orig_msg_id: 'm_9',
    })
    await drain(clock, () => w.submittedPrompts.length === 1)
    expect(w.submittedPrompts[0]).toBe(
      '<peer-idle-notice peer="agy-reviewer [c8d9cf]" harness="agy" session="sess-123" orig-msg-id="m_9">Peer agy-reviewer [c8d9cf] (agy) is now idle.</peer-idle-notice>',
    )

    await endSession($)
  })

  test('replaced frame from bridge disconnects cleanly and stops reconnecting for that stale generation', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION, ref: SESSION_REF } })
    await drain(clock)

    w.bridge.pushStdout({ event: 'replaced' })
    w.bridge.close()
    await drain(clock)

    // Advance well past all reconnect backoff delays: zero reconnects must occur
    await clock.advance(60_000)
    await drain(clock)
    expect(w.openedArgvs.length).toBe(1)

    const status = await runIntercom($, 'status', { kind: 'composer' })
    expect(status.text).toMatch(/^bridge=disconnected/)

    // Policy command also cleanly refuses while replaced/disconnected
    const pol = await runPolicy($, 'hold', { kind: 'composer' })
    expect(pol.exitCode).toBe(1)
    expect(pol.text).toContain('bridge is disconnected')

    await endSession($)
  })

  test('session.end with reason=clear calls next(e) first, ignores late old-bridge exit via bridgeGen, and rotates onto new session id', async ($, on) => {
    const NEXT_SESSION = '11111111-2222-4333-8444-555555555555'
    const q1 = makeBridgeQueue()
    const q2 = makeBridgeQueue()
    const w = createWorld({
      bridgeQueues: [q1, q2],
      closeAutoExitsBridge: false,
    })
    const clock = wireStubs(on, w)

    await startSession($, true)
    await drain(clock, () => w.openedArgvs.length === 1)
    expect(w.openedArgvs[0]).toContain(SESSION)

    w.sessionId = NEXT_SESSION
    await endSession($, 'clear', SESSION)
    expect(w.closedCount).toBe(1)
    // session.end must call next(e) BEFORE stopBridge closes the process.
    expect(w.eventsOrder[0]).toBe('session.end.next')
    expect(w.eventsOrder[1]).toBe('process.close')

    // Old bridge exits asynchronously AFTER rotation timer was scheduled:
    // onBridgeClosed with stale gen must NOT cancel the 50ms rotation timer!
    q1.close()
    await drain(clock)
    expect(w.openedArgvs.length).toBe(1)

    await clock.advance(50)
    await drain(clock, () => w.openedArgvs.length === 2)
    expect(w.openedArgvs[1]).toContain(NEXT_SESSION)

    q2.close()
    await endSession($, 'other', NEXT_SESSION)
  })

  test('stale startBridge racing with session.end closes the newly opened process immediately', async ($, on) => {
    let releaseOpen: (() => void) | undefined
    const w = createWorld({
      onProcessOpen: () =>
        new Promise<void>((resolve) => {
          releaseOpen = resolve
        }),
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    expect(w.closedCount).toBe(0)

    // End the session while process.open is still pending!
    await endSession($, 'other', SESSION)

    // Now the stale process.open finally resolves: bridgeGen check must close it immediately.
    releaseOpen?.()
    await drain(clock, () => w.closedCount === 1)
    expect(w.closedCount).toBe(1)
  })

  test('abortedTurnIds suppresses stale turn.complete presence:idle and drain even across turn.start reordering', async ($, on) => {
    const claims: string[] = []
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          claims.push(String(payload.claimer))
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: 'm_now_1' }],
              formatted_block: '<cross-session-message message-id="m_now_1" priority="now">URGENT</cross-session-message>',
            },
          }
        }
        return undefined
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock)

    await $.turn.start({ text: 'work', turnId: 'turn-old' })
    await drain(clock, () => w.sentCmds.some((c) => c.cmd === 'presence' && c.status === 'busy'))

    // Queue a deferred message too so a bogus turn-end drain would be immediately visible.
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_later', priority: 'later' } })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_now_1', priority: 'now' } })
    await drain(clock, () => w.submittedPrompts.length === 1)

    expect(w.abortedTurns).toEqual(['turn-old'])
    expect(claims).toEqual(['claude-mod-now'])

    // New turn starts BEFORE aborted turn-old's turn.complete arrives!
    await $.turn.start({ text: 'urgent-turn', turnId: 'turn-new' })
    await $.turn.complete({ answer: '', durationMs: 5, isAborted: true, turnId: 'turn-old', reason: 'aborted' })
    await drain(clock)

    // Stale turn.complete for turn-old must NOT send presence:idle and must NOT drain inbox!
    expect(w.sentCmds.filter((c) => c.cmd === 'presence' && c.status === 'idle')).toEqual([])
    expect(claims).toEqual(['claude-mod-now'])

    // Also verify a normal turn.complete bails if a newer turn has already started (S.isBusy === true).
    const idleCountBefore = w.sentCmds.filter((c) => c.cmd === 'presence' && c.status === 'idle').length
    const pComplete = $.turn.complete({ answer: 'ok', durationMs: 10, isAborted: false, turnId: 'turn-new', reason: 'answer' })
    const pStart = $.turn.start({ text: 'human-fast', turnId: 'turn-newer' })
    await Promise.all([pComplete, pStart])
    await drain(clock)
    expect(w.sentCmds.filter((c) => c.cmd === 'presence' && c.status === 'idle').length).toBe(idleCountBefore)

    await endSession($)
  })

  test('hanging prompt.submit does not block deliveryChain for a subsequent priority=now message', async ($, on) => {
    let releaseFirst: ((v: { text: string }) => void) | undefined
    let submitCalls = 0
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          const ids = (payload.message_ids as string[] | undefined) ?? ['m_x']
          const id = ids[0] ?? 'm_x'
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: id }],
              formatted_block: `<cross-session-message message-id="${id}">msg ${id}</cross-session-message>`,
            },
          }
        }
        return undefined
      },
      onPromptSubmit: (text) => {
        submitCalls += 1
        if (submitCalls === 1) {
          return new Promise<{ text: string }>((resolve) => {
            releaseFirst = resolve
          })
        }
        return { text }
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock)

    // First idle deliver triggers a hanging prompt.submit.
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_1', priority: 'next' } })
    await drain(clock, () => w.submittedPrompts.length === 1)

    // Start a turn, then send a priority=now while the first prompt.submit promise is STILL unsettled.
    await $.turn.start({ text: 'running', turnId: 'turn-block' })
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_2', priority: 'now' } })
    await drain(clock, () => w.submittedPrompts.length === 2)

    expect(w.abortedTurns).toEqual(['turn-block'])
    expect(w.submittedPrompts[1]).toContain('m_2')

    releaseFirst?.({ text: 'done' })
    await drain(clock)
    await endSession($)
  })

  test('prompt.submit failure or drop rolls back claimed messages via rollback_claim RPC', async ($, on) => {
    const rollbacks: Record<string, unknown>[] = []
    let mode: 'reject' | 'drop' = 'reject'
    const w = createWorld({
      rpcHandler: (op, payload, reqId) => {
        if (op === 'claim_inbox') {
          const ids = (payload.message_ids as string[] | undefined) ?? ['m_fail']
          return {
            event: 'rpc_result',
            req_id: reqId,
            ok: true,
            result: {
              count: 1,
              messages: [{ message_id: ids[0] }],
              formatted_block: `<cross-session-message message-id="${ids[0]}">body</cross-session-message>`,
            },
          }
        }
        if (op === 'rollback_claim') {
          rollbacks.push(payload)
          return { event: 'rpc_result', req_id: reqId, ok: true, result: { rolled_back: 1 } }
        }
        return undefined
      },
      onPromptSubmit: () => {
        if (mode === 'reject') {
          return Promise.reject(new Error('host rejected submit'))
        }
        return { drop: 'busy' }
      },
    })
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({ event: 'ready', session: { session_id: SESSION } })
    await drain(clock)

    // 1. Rejection rolls back claimed message
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_rej', priority: 'next' } })
    await drain(clock, () => rollbacks.length === 1)
    expect(rollbacks[0]).toEqual({
      session_id: SESSION,
      message_ids: ['m_rej'],
      expected_claimer: 'claude-mod-idle',
      detail: 'prompt.submit failed',
    })

    // 2. Drop result also rolls back claimed message
    mode = 'drop'
    w.bridge.pushStdout({ event: 'deliver', message: { message_id: 'm_drop', priority: 'next' } })
    await drain(clock, () => rollbacks.length === 2)
    expect(rollbacks[1]).toEqual({
      session_id: SESSION,
      message_ids: ['m_drop'],
      expected_claimer: 'claude-mod-idle',
      detail: 'prompt.submit failed',
    })

    await endSession($)
  })

  test('fenced ready session includes fence and session_token in once-per-session [intercom] banner', async ($, on) => {
    const w = createWorld()
    const clock = wireStubs(on, w)

    await startSession($, false)
    await drain(clock, () => w.openedArgvs.length === 1)
    w.bridge.pushStdout({
      event: 'ready',
      session: {
        session_id: SESSION,
        ref: SESSION_REF,
        privacy_fence: 'PrivateAlpha',
        session_token: 'demo',
      },
    })
    await drain(clock)

    const first = await $.prompt.submit({
      text: 'hello fenced',
      wait: false,
      origin: { kind: 'composer' },
    } as never)
    expect(first.context).toEqual([
      `[intercom] session=${SESSION} ref=${SESSION_REF} harness=claude fence=PrivateAlpha token=demo`,
    ])

    // Second prompt does not repeat the fenced banner.
    const second = await $.prompt.submit({
      text: 'second fenced',
      wait: false,
      origin: { kind: 'composer' },
    } as never)
    expect(second.context).toBeUndefined()

    await endSession($)
  })
})

// ---------------------------------------------------------------------------
// Code Mode safety invariant

describe('Code Mode safety', () => {
  test('register() hooks zero Code-Mode-blocking events and zero tool.call/classic.* events', () => {
    const BLOCKING = new Set([
      'tool.call',
      'tool.check',
      'tool.judge',
      'tool.run',
      'classic.PreToolUse',
      'classic.PermissionRequest',
      'classic.PermissionDenied',
      'classic.PostToolUse',
      'classic.PostToolUseFailure',
      'agent.offer',
      'agent.spawn',
      'session.send',
      'classic.TaskCreated',
      'classic.TaskCompleted',
      'classic.Elicitation',
      'classic.ElicitationResult',
      'classic.WorktreeCreate',
    ])

    const events: string[] = []
    const on = (event: string) => {
      events.push(event)
      return { catch: () => undefined }
    }
    register(on as unknown as On, {} as never)

    expect([...events].sort()).toEqual([
      'command.run',
      'command.run',
      'prompt.submit',
      'session.end',
      'session.start',
      'turn.complete',
      'turn.start',
    ])
    for (const ev of events) {
      expect(BLOCKING.has(ev)).toBe(false)
      expect(ev.startsWith('classic.')).toBe(false)
      expect(ev.startsWith('tool.')).toBe(false)
    }
  })
})
