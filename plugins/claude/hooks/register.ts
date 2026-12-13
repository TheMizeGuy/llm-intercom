/**
 * LLM Intercom bridge for Claude Code.
 *
 * - Opens `~/.local/share/llm-intercom/intercom/claude_bridge.py` via `$.process.open` on
 *   `session.start` for bidirectional NDJSON communication with the local
 *   LLM Intercom broker.
 * - Routes inbound `deliver` frames by priority:
 *     - idle -> atomic `claim_inbox` RPC + `$.prompt.submit`
 *     - busy + `now` -> atomic `claim_inbox` + `$.turn.abort` + `$.prompt.submit`
 *     - busy + `next` -> left for the Code-Mode-safe `PostToolUse` command hook
 *       (`hooks/cli/drain_next.py`), with `turn.complete` fallback
 *     - busy + `later` -> drained at `turn.complete`
 * - Tracks `prompt.submit` (composer -> `human_turn` loop-breaker reset + once-per-session
 *   `[intercom] session=<id> ref=<6hex>` banner), `turn.start` (`busy`), and
 *   `turn.complete` (`idle` + deferred inbox drain).
 * - Registers `/intercom` (any origin, no model turn) and owner-only
 *   `/intercom-policy <allow|hold|refuse>` (`e.origin.kind === 'composer'` strictly).
 * - Registers zero Code-Mode-blocking events (`tool.call`, `tool.run`, `classic.*`, etc.);
 *   intercom MCP tools are served via the plugin's `.mcp.json`.
 *
 * Every function that touches `$` is declared at top level of this file; pure
 * helpers live in `./lib`.
 */

import type { Child, CommandRunResult, EngineInterface, Register, Timer } from 'claude-code'

import {
  COMMAND_POLICY,
  COMMAND_STATUS,
  decideDeliveryAction,
  encodeBridgeCmd,
  extractClaimedIds,
  formatIdleNotice,
  formatInboxText,
  formatPeersText,
  formatSessionBanner,
  formatStatusText,
  INTERCOM_USAGE,
  normalizeInboundPolicy,
  normalizePriority,
  parseBridgeFrame,
  parseIntercomArgs,
  parsePolicyArgs,
  PLUGIN,
  POLICY_USAGE,
  sessionRef,
  splitNdjsonChunk,
  type BridgeCmd,
  type BridgeDeliverFrame,
  type BridgeFrame,
  type BridgePeerIdleNoticeFrame,
  type BridgeRpcResultFrame,
  type InboundPolicy,
  type IntercomMessageSummary,
  type IntercomSessionSummary,
} from './lib/intercom'

const DEFAULT_BRIDGE_DIR = '.local/share/llm-intercom/intercom'
const RPC_TIMEOUT_MS = 5_000
const POLICY_RPC_TIMEOUT_MS = 4_000
const COMMAND_RPC_TIMEOUT_MS = 1_500
const RECONNECT_DELAYS_MS = [1_000, 2_000, 5_000, 10_000, 30_000] as const
const MAX_RECONNECTS = RECONNECT_DELAYS_MS.length
const MAX_PENDING_IDLE_NOTICES = 8
const MAX_CONSECUTIVE_DRAINS = 12

type BridgeHandle = {
  id: number
  gen: number
  token: Child
  argv: string[]
  closed: boolean
  replaced: boolean
  lateClaims: Map<string, { sessionId: string; claimer: string }>
  abortingClaim?: RollbackInfo
  withdrawn?: Set<string>
  sessionToken?: string
}

type PendingRpc = {
  resolve: (frame: BridgeRpcResultFrame) => void
  reject: (err: Error) => void
  timer: Timer | null
}

type RollbackInfo = {
  sessionId: string
  claimedIds: readonly string[]
  claimer: string
}

type State = {
  home: string
  sessionId: string
  sessionRef: string
  privacyFence: string
  sessionToken: string
  cwd: string
  bannerSentForSession: string
  fencedBannerSentForSession: string
  bridge: BridgeHandle | null
  bridgeSeq: number
  bridgeGen: number
  bridgeState: 'connected' | 'starting' | 'disconnected'
  readyWaiters: (() => void)[]
  stopping: boolean
  reconnectAttempt: number
  reconnectTimer: Timer | null
  rpcSeq: number
  pendingRpcs: Map<string, PendingRpc>
  activeTurnId: string | null
  isBusy: boolean
  abortedTurnIds: Set<string>
  hasPendingDeferred: boolean
  consecutiveDrains: number
  pendingHumanTurn: boolean
  pendingIdleNotices: string[]
  deliveryChain: Promise<void>
  inboundPolicy: InboundPolicy
  peersCount: number
  unreadCount: number
}

function initialState(): State {
  return {
    home: '',
    sessionId: '',
    sessionRef: '',
    privacyFence: '',
    sessionToken: '',
    cwd: '',
    bannerSentForSession: '',
    fencedBannerSentForSession: '',
    bridge: null,
    bridgeSeq: 0,
    bridgeGen: 0,
    bridgeState: 'disconnected',
    readyWaiters: [],
    stopping: false,
    reconnectAttempt: 0,
    reconnectTimer: null,
    rpcSeq: 0,
    pendingRpcs: new Map(),
    activeTurnId: null,
    isBusy: false,
    abortedTurnIds: new Set(),
    hasPendingDeferred: false,
    consecutiveDrains: 0,
    pendingHumanTurn: false,
    pendingIdleNotices: [],
    deliveryChain: Promise.resolve(),
    inboundPolicy: 'allow',
    peersCount: 0,
    unreadCount: 0,
  }
}

let S: State = initialState()

function errText(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function debug($: EngineInterface, what: string, error?: unknown): void {
  try {
    const suffix = error === undefined ? '' : `: ${errText(error)}`
    $.ui.log(`${PLUGIN}: ${what}${suffix}`, { to: 'debug' })
  } catch {
    // no log surface
  }
}

// ---------------------------------------------------------------------------
// Bridge transport ($.process.open / send / read / close)

async function sendBridgeCmd($: EngineInterface, cmd: BridgeCmd): Promise<boolean> {
  const handle = S.bridge
  if (handle === null || handle.closed) {
    return false
  }
  try {
    await $.process.send({ token: handle.token, text: encodeBridgeCmd(cmd) })
    return true
  } catch (error) {
    debug($, `bridge send (${cmd.cmd}) failed`, error)
    return false
  }
}

function rejectAllPendingRpcs(reason: string): void {
  for (const [id, waiter] of S.pendingRpcs.entries()) {
    waiter.timer?.cancel()
    waiter.reject(new Error(reason))
    S.pendingRpcs.delete(id)
  }
}

async function bridgeRpc(
  $: EngineInterface,
  op: string,
  payload: Record<string, unknown>,
  timeoutMs = RPC_TIMEOUT_MS,
): Promise<BridgeRpcResultFrame> {
  const handle = S.bridge
  if (handle === null || handle.closed) {
    return { event: 'rpc_result', req_id: '', ok: false, code: 'E_BRIDGE_OFFLINE', error: 'bridge not connected' }
  }
  const reqId = `r_${++S.rpcSeq}`
  const waiterPromise = new Promise<BridgeRpcResultFrame>((resolve, reject) => {
    let timer: Timer | null = null
    try {
      timer = $.clock.after(timeoutMs, () => {
        if (S.pendingRpcs.delete(reqId)) {
          reject(new Error(`RPC ${op} timed out after ${timeoutMs}ms`))
          if (op === 'claim_inbox' && typeof payload.session_id === 'string' && typeof payload.claimer === 'string') {
            handle.lateClaims.set(reqId, { sessionId: payload.session_id, claimer: payload.claimer })
            $.clock.after(30_000, () => { handle.lateClaims.delete(reqId) })
          }
        }
      })
    } catch {
      timer = null
    }
    S.pendingRpcs.set(reqId, { resolve, reject, timer })
  })

  const result = waiterPromise.catch((error: unknown): BridgeRpcResultFrame => ({
    event: 'rpc_result', req_id: reqId, ok: false, code: 'E_RPC_TIMEOUT', error: errText(error),
  }))
  const sent = await sendBridgeCmd($, {
    cmd: 'rpc',
    req_id: reqId,
    op,
    payload,
    timeout: Math.max(1, Math.ceil(timeoutMs / 1000)),
  })
  if (!sent) {
    const waiter = S.pendingRpcs.get(reqId)
    if (waiter !== undefined) {
      waiter.timer?.cancel()
      S.pendingRpcs.delete(reqId)
    }
    return { event: 'rpc_result', req_id: reqId, ok: false, code: 'E_BRIDGE_SEND', error: 'failed to write to bridge stdin' }
  }

  return result
}

function wakeReadyWaiters(): void {
  const waiters = S.readyWaiters.splice(0, S.readyWaiters.length)
  for (const wake of waiters) {
    wake()
  }
}

function isCurrentGen(gen: number): boolean {
  return gen === S.bridgeGen && !S.stopping
}

async function rollbackClaim(
  $: EngineInterface,
  sessionId: string,
  claimedIds: readonly string[],
  claimer: string,
  detail: string,
  owner = S.bridge,
  timeoutMs = RPC_TIMEOUT_MS,
): Promise<void> {
  if (sessionId === '' || claimedIds.length === 0) {
    return
  }
  if (owner && (owner.closed || S.bridge !== owner)) {
    return recoverClaim($, owner, { sessionId, claimedIds, claimer }, detail)
  }
  const res = await bridgeRpc(
    $,
    'rollback_claim',
    {
      session_id: sessionId,
      message_ids: [...claimedIds],
      expected_claimer: claimer,
      detail,
    },
    timeoutMs,
  )
  if (!res.ok) {
    debug($, `rollback_claim failed (${claimer}): ${res.error ?? 'unknown'}`)
  }
}

function submitPromptDetached(
  $: EngineInterface,
  text: string,
  label: string,
  rollback?: RollbackInfo,
): void {
  const owner = S.bridge
  void $.prompt.submit({ text }).then(
    (res) => {
      if (res.drop !== undefined) {
        debug($, `${label} prompt.submit dropped: ${res.drop}`)
        if (rollback && rollback.claimedIds.length > 0) {
          void rollbackClaim($, rollback.sessionId, rollback.claimedIds, rollback.claimer, 'prompt.submit failed', owner)
        }
      }
    },
    (error: unknown) => {
      debug($, `${label} prompt.submit failed`, error)
      if (rollback && rollback.claimedIds.length > 0) {
        void rollbackClaim($, rollback.sessionId, rollback.claimedIds, rollback.claimer, 'prompt.submit failed', owner)
      }
    },
  )
}

function enqueueDelivery($: EngineInterface, work: () => Promise<void>): void {
  const gen = S.bridgeGen
  S.deliveryChain = S.deliveryChain
    .then(async () => {
      if (!isCurrentGen(gen)) return
      const handle = S.bridge
      if (handle) handle.withdrawn = new Set()
      try {
        await work()
      } finally {
        if (handle) handle.withdrawn = undefined
      }
    })
    .catch((error: unknown) => debug($, 'delivery task failed', error))
}

async function handleDeliver($: EngineInterface, frame: BridgeDeliverFrame): Promise<void> {
  const handle = S.bridge
  if (!handle || handle.closed) return
  const msg = frame.message
  const msgId = typeof msg.message_id === 'string' && msg.message_id !== '' ? msg.message_id : undefined
  const priority = normalizePriority(msg.priority)
  const noWake = msg.no_wake === true

  if (noWake && !S.isBusy) {
    // Leave quiet messages queued for the inbox.
    return
  }

  const action = decideDeliveryAction(S.isBusy, priority)

  if (action === 'defer_to_post_tool' || action === 'defer_to_turn_end') {
    S.hasPendingDeferred = true
    return
  }

  if (action === 'abort_and_submit' && noWake) {
    S.hasPendingDeferred = true
    return
  }

  const sessionId = S.sessionId
  if (sessionId === '' || S.stopping) {
    return
  }

  const isPreempt = action === 'abort_and_submit'
  const claimer = isPreempt ? 'claude-mod-now' : 'claude-mod-idle'
  const claimPayload: Record<string, unknown> = {
    session_id: sessionId,
    priorities: isPreempt ? ['now'] : ['now', 'next', 'later'],
    claimer,
    max_count: 1,
    format_mode: isPreempt ? 'busy' : 'idle',
  }
  if (msgId !== undefined) {
    claimPayload.message_ids = [msgId]
  }

  const claimed = await bridgeRpc($, 'claim_inbox', claimPayload, RPC_TIMEOUT_MS)
  if (!claimed.ok || !claimed.result) {
    debug($, `claim_inbox failed for ${msgId ?? 'inbox'}: ${claimed.error ?? 'unknown'}`)
    return
  }
  const block = typeof claimed.result.formatted_block === 'string' ? claimed.result.formatted_block.trim() : ''
  const count = typeof claimed.result.count === 'number' ? claimed.result.count : 0
  if (count === 0) {
    return
  }
  const claimedIds = extractClaimedIds(claimed.result, msgId)
  if (block === '' || claimedIds.some((id) => handle.withdrawn?.has(id))) {
    await rollbackClaim($, sessionId, claimedIds, claimer, 'empty or withdrawn claim', handle)
    return
  }

  if (!isCurrentGen(handle.gen) || S.bridge !== handle || S.sessionId !== sessionId) {
    await rollbackClaim($, sessionId, claimedIds, claimer, 'session ended before submit', handle)
    return
  }

  const shouldPreempt = isPreempt || (S.isBusy && priority === 'now' && !noWake)
  if (!shouldPreempt && S.isBusy) {
    await rollbackClaim($, sessionId, claimedIds, claimer, 'session became busy before submit')
    if (isCurrentGen(handle.gen)) S.hasPendingDeferred = true
    return
  }

  if (shouldPreempt) {
    const turnId = S.activeTurnId
    if (turnId !== null) {
      if (S.abortedTurnIds.size >= 32) {
        S.abortedTurnIds.clear()
      }
      S.abortedTurnIds.add(turnId)
      handle.abortingClaim = { sessionId, claimedIds, claimer }
      await $.turn.abort({ turnId }).catch((error: unknown) => {
        if (isCurrentGen(handle.gen)) S.abortedTurnIds.delete(turnId)
        debug($, `turn.abort(${turnId}) failed`, error)
      })
      if (!isCurrentGen(handle.gen) || S.bridge !== handle || S.sessionId !== sessionId) return
      handle.abortingClaim = undefined
      if (claimedIds.some((id) => handle.withdrawn?.has(id))) {
        S.abortedTurnIds.delete(turnId)
        await rollbackClaim($, sessionId, claimedIds, claimer, 'withdrawn during abort', handle)
        return
      }
    }
    submitPromptDetached($, block, 'preempt', { sessionId, claimedIds, claimer })
    return
  }

  submitPromptDetached($, block, 'idle', { sessionId, claimedIds, claimer })
}

async function handlePeerIdleNotice($: EngineInterface, frame: BridgePeerIdleNoticeFrame): Promise<void> {
  const gen = S.bridgeGen
  const handle = S.bridge
  const notice = formatIdleNotice(frame)
  if (frame.message_id && S.sessionId !== '' && !S.stopping) {
    if (S.isBusy) {
      S.hasPendingDeferred = true
      return
    }
    const sessionId = S.sessionId
    const claimer = 'claude-mod-idle-notice'
    const claimed = await bridgeRpc(
      $,
      'claim_inbox',
      {
        session_id: sessionId,
        priorities: ['now', 'next', 'later'],
        claimer,
        max_count: 1,
        format_mode: 'idle',
        message_ids: [frame.message_id],
      },
      RPC_TIMEOUT_MS,
    )
    if (!claimed.ok || !claimed.result) {
      debug($, `claim_inbox failed for idle notice ${frame.message_id}: ${claimed.error ?? 'unknown'}`)
      return
    }
    const count = typeof claimed.result.count === 'number' ? claimed.result.count : 0
    if (count === 0) {
      return
    }
    const claimedIds = extractClaimedIds(claimed.result, frame.message_id)
    if (!isCurrentGen(gen) || S.isBusy || S.sessionId !== sessionId || handle !== S.bridge ||
        claimedIds.some((id) => handle?.withdrawn?.has(id))) {
      await rollbackClaim($, sessionId, claimedIds, claimer, 'idle notice delivery interrupted', handle)
      if (isCurrentGen(gen) && S.sessionId === sessionId) {
        S.hasPendingDeferred = true
      }
      return
    }
    const block = typeof claimed.result.formatted_block === 'string' ? claimed.result.formatted_block.trim() : ''
    submitPromptDetached($, block || notice, 'peer_idle_notice', { sessionId, claimedIds, claimer })
    return
  }
  if (S.isBusy) {
    if (S.pendingIdleNotices.length < MAX_PENDING_IDLE_NOTICES) {
      S.pendingIdleNotices.push(notice)
    }
    return
  }
  submitPromptDetached($, notice, 'peer_idle_notice')
}

async function handleTurnComplete($: EngineInterface, turnId?: string): Promise<void> {
  const gen = S.bridgeGen
  if (turnId && S.abortedTurnIds.has(turnId)) {
    S.abortedTurnIds.delete(turnId)
    return
  }
  if (S.isBusy || S.stopping) {
    return
  }

  await sendBridgeCmd($, { cmd: 'presence', status: 'idle' })

  if (S.isBusy || !isCurrentGen(gen)) {
    return
  }

  const notices = S.pendingIdleNotices.splice(0, S.pendingIdleNotices.length)
  const shouldClaim = S.hasPendingDeferred || S.unreadCount > 0
  S.hasPendingDeferred = false

  const parts: string[] = []
  let claimedIds: string[] = []
  const sessionId = S.sessionId
  const handle = S.bridge
  const claimer = 'claude-mod-turn-end'

  if (shouldClaim && sessionId !== '' && S.bridge !== null && S.bridgeState === 'connected' && S.consecutiveDrains < MAX_CONSECUTIVE_DRAINS) {
    const claimed = await bridgeRpc(
      $,
      'claim_inbox',
      {
        session_id: sessionId,
        priorities: ['now', 'next', 'later'],
        claimer,
        max_count: 10,
        format_mode: 'idle',
      },
      RPC_TIMEOUT_MS,
    )
    if (claimed.ok && claimed.result) {
      const count = typeof claimed.result.count === 'number' ? claimed.result.count : 0
      const block = typeof claimed.result.formatted_block === 'string' ? claimed.result.formatted_block.trim() : ''
      if (count > 0 && block !== '') {
        claimedIds = extractClaimedIds(claimed.result)
        parts.push(block)
      } else if (count > 0) {
        await rollbackClaim($, sessionId, extractClaimedIds(claimed.result), claimer, 'empty claim response', handle)
      }
    }
  }

  if (S.isBusy || !isCurrentGen(gen) || S.sessionId !== sessionId || handle !== S.bridge ||
      claimedIds.some((id) => handle?.withdrawn?.has(id))) {
    if (claimedIds.length > 0) {
      await rollbackClaim($, sessionId, claimedIds, claimer, 'turn-end delivery interrupted', handle)
      if (isCurrentGen(gen) && S.sessionId === sessionId) {
        S.hasPendingDeferred = true
      }
    }
    if (isCurrentGen(gen) && S.sessionId === sessionId && notices.length > 0) {
      const room = MAX_PENDING_IDLE_NOTICES - S.pendingIdleNotices.length
      if (room > 0) {
        S.pendingIdleNotices.unshift(...notices.slice(0, room))
      }
    }
    return
  }

  for (const notice of notices) {
    parts.push(notice)
  }

  if (parts.length === 0) {
    return
  }
  if (S.consecutiveDrains >= MAX_CONSECUTIVE_DRAINS) {
    if (claimedIds.length > 0) {
      await rollbackClaim($, sessionId, claimedIds, claimer, 'drain cap reached')
    }
    debug($, `drain cap (${MAX_CONSECUTIVE_DRAINS}) reached; waiting for human turn`)
    return
  }
  S.consecutiveDrains += 1
  submitPromptDetached(
    $,
    parts.join('\n\n'),
    'turn-end',
    claimedIds.length > 0 ? { sessionId, claimedIds, claimer } : undefined,
  )
}

function handleBridgeFrame($: EngineInterface, handle: BridgeHandle, frame: BridgeFrame): void {
  if (handle.closed || handle.gen !== S.bridgeGen || S.bridge !== handle) {
    return
  }
  switch (frame.event) {
    case 'rpc_result': {
      const waiter = S.pendingRpcs.get(frame.req_id)
      if (waiter !== undefined) {
        waiter.timer?.cancel()
        S.pendingRpcs.delete(frame.req_id)
        waiter.resolve(frame)
      } else {
        const late = handle.lateClaims.get(frame.req_id)
        handle.lateClaims.delete(frame.req_id)
        if (late && frame.ok && frame.result) {
          void rollbackClaim($, late.sessionId, extractClaimedIds(frame.result), late.claimer, 'late claim after RPC timeout')
        }
      }
      return
    }
    case 'ready': {
      S.bridgeState = 'connected'
      S.reconnectAttempt = 0
      wakeReadyWaiters()
      if (frame.session?.ref && typeof frame.session.ref === 'string') {
        S.sessionRef = frame.session.ref
      }
      const policy = normalizeInboundPolicy(frame.session?.inbound_policy)
      if (policy !== undefined) {
        S.inboundPolicy = policy
      }
      const fence = typeof frame.session?.privacy_fence === 'string' ? frame.session.privacy_fence.trim() : ''
      const token = typeof frame.session?.session_token === 'string' ? frame.session.session_token.trim() : ''
      S.privacyFence = fence
      S.sessionToken = token
      handle.sessionToken = token
      if (fence !== '' && token !== '' && S.fencedBannerSentForSession !== S.sessionId) {
        S.bannerSentForSession = ''
      }
      return
    }
    case 'offline': {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      return
    }
    case 'badge': {
      S.peersCount = frame.peers
      S.unreadCount = frame.unread
      return
    }
    case 'deliver': {
      enqueueDelivery($, () => handleDeliver($, frame))
      return
    }
    case 'peer_idle_notice': {
      enqueueDelivery($, () => handlePeerIdleNotice($, frame))
      return
    }
    case 'peer_message_status': {
      debug($, `receipt ${frame.message_id ?? '?'}: ${frame.status ?? '?'}${frame.detail ? ` (${frame.detail})` : ''}`)
      return
    }
    case 'message_control': {
      if (frame.message_id && (frame.action === 'cancel' || frame.action === 'supersede')) {
        handle.withdrawn?.add(frame.message_id)
      }
      debug($, `control ${frame.action ?? '?'} for ${frame.message_id ?? '?'}`)
      return
    }
    case 'replaced': {
      handle.replaced = true
      handle.closed = true
      if (S.bridge === handle) {
        S.bridge = null
        S.bridgeState = 'disconnected'
        wakeReadyWaiters()
        rejectAllPendingRpcs('bridge replaced by newer subscriber')
      }
      if (handle.gen === S.bridgeGen) {
        S.bridgeGen += 1
        S.reconnectTimer?.cancel()
        S.reconnectTimer = null
      }
      debug($, 'bridge replaced by newer subscriber; stopping reconnect for stale generation')
      return
    }
  }
}

async function recoverClaim($: EngineInterface, handle: BridgeHandle, claim: RollbackInfo, detail: string): Promise<void> {
  const payload: Record<string, unknown> = {
    session_id: claim.sessionId, message_ids: [...claim.claimedIds],
    expected_claimer: claim.claimer, detail,
  }
  if (handle.sessionToken) payload.session_token = handle.sessionToken
  try {
    const { token } = await $.process.open({ argv: [...handle.argv, '--rollback-only'] })
    try {
      await $.process.send({ token, text: encodeBridgeCmd({
        cmd: 'rpc', req_id: 'recovery', op: 'rollback_claim', payload, timeout: 1,
      }) })
      const piece = await $.process.read({ token })
      if (!('exit' in piece) || piece.exit.code !== 0) debug($, 'claim recovery failed')
    } finally {
      await $.process.close({ token }).catch(() => undefined)
    }
  } catch (error) {
    debug($, 'claim recovery failed', error)
  }
}

function onBridgeClosed($: EngineInterface, handle: BridgeHandle, gen: number): void {
  if (handle.abortingClaim) {
    void recoverClaim($, handle, handle.abortingClaim, 'bridge closed during abort')
    handle.abortingClaim = undefined
  }
  handle.closed = true
  if (S.bridge === handle) {
    S.bridge = null
    if (gen === S.bridgeGen) {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      rejectAllPendingRpcs('bridge closed')
    }
  }
  if (!handle.replaced) scheduleReconnect($, gen)
}

function scheduleReconnect($: EngineInterface, gen: number): void {
  if (!isCurrentGen(gen) || S.reconnectAttempt >= MAX_RECONNECTS) {
    return
  }
  const delay = RECONNECT_DELAYS_MS[S.reconnectAttempt] ?? 30_000
  S.reconnectAttempt += 1
  try {
    S.reconnectTimer?.cancel()
    S.reconnectTimer = $.clock.after(delay, () => {
      S.reconnectTimer = null
      if (gen === S.bridgeGen && !S.stopping && S.bridge === null) {
        void startBridge($)
      }
    })
  } catch (error) {
    debug($, 'bridge reconnect timer failed', error)
  }
}

async function readBridgeLoop($: EngineInterface, handle: BridgeHandle): Promise<void> {
  let carry = ''
  try {
    while (!handle.closed && S.bridge === handle && handle.gen === S.bridgeGen) {
      const piece = await $.process.read({ token: handle.token })
      if ('exit' in piece) {
        debug($, `bridge exited (code=${String(piece.exit.code)}, signal=${String(piece.exit.signal)})`)
        break
      }
      if (piece.stream === 'stderr') {
        if ('text' in piece && piece.text.trim() !== '') {
          debug($, `bridge stderr: ${piece.text.trim().slice(0, 240)}`)
        }
        continue
      }
      if ('text' in piece) {
        const { lines, rest } = splitNdjsonChunk(carry, piece.text)
        carry = rest
        for (const line of lines) {
          const frame = parseBridgeFrame(line)
          if (frame !== undefined) {
            handleBridgeFrame($, handle, frame)
          }
        }
      }
    }
  } catch (error) {
    if (!handle.closed && !S.stopping) {
      const msg = errText(error)
      if (msg.includes('aborted')) {
        debug($, 'bridge read stopped on host abort')
      } else {
        debug($, 'bridge read loop failed', error)
      }
    }
  } finally {
    onBridgeClosed($, handle, handle.gen)
  }
}

async function startBridge($: EngineInterface): Promise<void> {
  if (S.stopping || S.bridge !== null || S.bridgeState === 'starting') {
    return
  }
  S.bridgeState = 'starting'
  const gen = ++S.bridgeGen
  try {
    const disabled = await $.env.get('LLM_INTERCOM_NO_BRIDGE').catch(() => undefined)
    if (!isCurrentGen(gen)) {
      return
    }
    if (disabled === '1') {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      return
    }

    if (S.sessionId === '') {
      const sid = await $.session.id().catch(() => '')
      if (!isCurrentGen(gen)) {
        return
      }
      S.sessionId = sid
    }
    if (S.sessionId === '') {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      debug($, 'bridge skipped: empty session id')
      return
    }
    if (S.sessionRef === '') {
      S.sessionRef = sessionRef(S.sessionId)
    }
    if (S.cwd === '') {
      const cwd = await $.session.cwd().catch(() => '')
      if (!isCurrentGen(gen)) {
        return
      }
      S.cwd = cwd
    }
    if (S.home === '') {
      const home = (await $.env.get('HOME').catch(() => undefined)) ?? ''
      if (!isCurrentGen(gen)) {
        return
      }
      S.home = home
    }

    const bridgeOverride = (await $.env.get('LLM_INTERCOM_BRIDGE_PATH').catch(() => undefined))?.trim()
    const moduleDir = (await $.env.get('LLM_INTERCOM_HOME').catch(() => undefined))?.trim()
    const socketOverride = (await $.env.get('LLM_INTERCOM_SOCKET').catch(() => undefined))?.trim()
    if (!isCurrentGen(gen)) {
      return
    }
    const directory = moduleDir || (S.home ? `${S.home}/${DEFAULT_BRIDGE_DIR}` : '')
    if (!bridgeOverride && !directory) {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      debug($, 'Set HOME or LLM_INTERCOM_BRIDGE_PATH to locate the bridge.')
      return
    }
    const bridgeScript = bridgeOverride || `${directory}/claude_bridge.py`
    const hookEnv = await $.process.hookEnv().catch(() => ({} as Record<string, string>))
    if (!isCurrentGen(gen)) {
      return
    }
    const parentPid = hookEnv.CLAUDE_PID && /^\d+$/.test(hookEnv.CLAUDE_PID) ? hookEnv.CLAUDE_PID : ''
    const model = await $.session.model().catch(() => '')
    if (!isCurrentGen(gen)) {
      return
    }
    const perms = await $.settings.read({ key: 'permissions' }).catch(() => undefined)
    if (!isCurrentGen(gen)) {
      return
    }
    const permMode =
      typeof perms === 'object' && perms !== null && typeof (perms as { defaultMode?: unknown }).defaultMode === 'string'
        ? ((perms as { defaultMode: string }).defaultMode)
        : ''

    const argv: string[] = [
      'python3',
      '-B',
      bridgeScript.startsWith('~/') && S.home ? S.home + bridgeScript.slice(1) : bridgeScript,
      '--session-id',
      S.sessionId,
      '--cwd',
      S.cwd || '/',
    ]
    if (parentPid !== '') {
      argv.push('--parent-pid', parentPid)
    }
    if (model !== '') {
      argv.push('--model', model)
    }
    if (permMode !== '') {
      argv.push('--permission-mode', permMode)
    }
    if (socketOverride) {
      argv.push('--socket', socketOverride.startsWith('~/') && S.home ? S.home + socketOverride.slice(1) : socketOverride)
    }

    const opened = await $.process.open({ argv, cwd: S.cwd || undefined })
    if (!isCurrentGen(gen)) {
      await $.process.close({ token: opened.token }).catch(() => undefined)
      return
    }

    const handle: BridgeHandle = { id: ++S.bridgeSeq, gen, argv, token: opened.token, closed: false, replaced: false, lateClaims: new Map() }
    S.bridge = handle

    if (S.pendingHumanTurn) {
      S.pendingHumanTurn = false
      void sendBridgeCmd($, { cmd: 'human_turn' })
    }
    if (S.isBusy) void sendBridgeCmd($, { cmd: 'presence', status: 'busy' })

    void readBridgeLoop($, handle)
  } catch (error) {
    if (gen === S.bridgeGen) {
      S.bridgeState = 'disconnected'
      wakeReadyWaiters()
      scheduleReconnect($, gen)
    }
    debug($, 'bridge open failed', error)
  }
}

async function stopBridge($: EngineInterface): Promise<void> {
  S.stopping = true
  const aborting = S.bridge?.abortingClaim
  if (aborting && S.bridge) {
    S.bridge.abortingClaim = undefined
    await rollbackClaim($, aborting.sessionId, aborting.claimedIds, aborting.claimer, 'session ended during abort', S.bridge, 400)
  }
  S.bridgeGen += 1
  S.reconnectTimer?.cancel()
  S.reconnectTimer = null
  const handle = S.bridge
  S.bridge = null
  S.bridgeState = 'disconnected'
  wakeReadyWaiters()
  rejectAllPendingRpcs('session ending')
  if (handle === null || handle.closed) {
    return
  }
  handle.closed = true
  try {
    await $.process.send({ token: handle.token, text: encodeBridgeCmd({ cmd: 'shutdown' }) }).catch(() => undefined)
    await $.process.close({ token: handle.token }).catch(() => undefined)
  } catch {
    // best-effort cleanup
  }
}

async function waitForBridgeReady($: EngineInterface, maxMs = 400): Promise<void> {
  if (S.bridgeState !== 'starting') {
    return
  }
  await new Promise<void>((resolve) => {
    let settled = false
    let timer: Timer | null = null
    const done = (): void => {
      if (settled) return
      settled = true
      timer?.cancel()
      const index = S.readyWaiters.indexOf(done)
      if (index >= 0) S.readyWaiters.splice(index, 1)
      resolve()
    }
    S.readyWaiters.push(done)
    try {
      timer = $.clock.after(maxMs, done)
    } catch {
      done()
    }
  })
}

// ---------------------------------------------------------------------------
// Slash commands

async function runStatusCommand($: EngineInterface, args: string): Promise<CommandRunResult> {
  const cmd = parseIntercomArgs(args)
  if (cmd.verb === 'help') {
    return { text: INTERCOM_USAGE, isTextDisplayOnly: true }
  }
  if (cmd.verb === 'bad') {
    return { text: `unknown arguments "${cmd.raw}".\n${INTERCOM_USAGE}`, exitCode: 2, isTextDisplayOnly: true }
  }

  if (S.bridgeState === 'starting') {
    await waitForBridgeReady($, 400)
  }

  if (S.sessionId === '') {
    S.sessionId = await $.session.id().catch(() => '')
    if (S.sessionId !== '') {
      S.sessionRef = sessionRef(S.sessionId)
    }
  }

  if (cmd.verb === 'peers') {
    if (S.bridge === null || S.bridgeState !== 'connected') {
      return { text: `bridge is ${S.bridgeState}; peer roster unavailable.`, isTextDisplayOnly: true }
    }
    const resp = await bridgeRpc($, 'list_peers', { session_id: S.sessionId, cwd: S.cwd }, COMMAND_RPC_TIMEOUT_MS)
    if (!resp.ok || !resp.result) {
      return { text: `list_peers failed (${resp.error ?? 'unknown error'}).`, isTextDisplayOnly: true }
    }
    const peers = Array.isArray(resp.result.peers) ? (resp.result.peers as IntercomSessionSummary[]) : []
    return { text: formatPeersText(peers, S.sessionId), isTextDisplayOnly: true }
  }

  if (cmd.verb === 'inbox') {
    if (S.bridge === null || S.bridgeState !== 'connected') {
      return { text: `bridge is ${S.bridgeState}; inbox unavailable.`, isTextDisplayOnly: true }
    }
    const resp = await bridgeRpc($, 'peek_inbox', { session_id: S.sessionId, include_held: true }, COMMAND_RPC_TIMEOUT_MS)
    if (!resp.ok || !resp.result) {
      return { text: `peek_inbox failed (${resp.error ?? 'unknown error'}).`, isTextDisplayOnly: true }
    }
    const messages = Array.isArray(resp.result.messages) ? (resp.result.messages as IntercomMessageSummary[]) : []
    return { text: formatInboxText(messages), isTextDisplayOnly: true }
  }

  // status
  let peers: IntercomSessionSummary[] | undefined
  let peersCount = S.peersCount
  if (S.bridge !== null && S.bridgeState === 'connected') {
    const resp = await bridgeRpc($, 'list_peers', { session_id: S.sessionId, cwd: S.cwd }, COMMAND_RPC_TIMEOUT_MS)
    if (resp.ok && resp.result && Array.isArray(resp.result.peers)) {
      peers = (resp.result.peers as IntercomSessionSummary[]).filter((p) => p.session_id !== S.sessionId)
      peersCount = peers.length
    }
  }

  return {
    text: formatStatusText({
      sessionId: S.sessionId,
      sessionRef: S.sessionRef || (S.sessionId ? sessionRef(S.sessionId) : '------'),
      bridgeState: S.bridgeState,
      inboundPolicy: S.inboundPolicy,
      peersCount,
      unreadCount: S.unreadCount,
      peers,
    }),
    isTextDisplayOnly: true,
  }
}

async function runPolicyCommand($: EngineInterface, args: string, originKind: string): Promise<CommandRunResult> {
  if (originKind !== 'composer') {
    return {
      text: `/${COMMAND_POLICY} is owner-only (typed at the prompt); refused for origin "${originKind}". Nothing changed.`,
      exitCode: 1,
      isTextDisplayOnly: true,
    }
  }

  const parsed = parsePolicyArgs(args)
  if (parsed.verb === 'status') {
    return { text: `inbound policy is ${S.inboundPolicy}. ${POLICY_USAGE}`, isTextDisplayOnly: true }
  }
  if (parsed.verb === 'bad') {
    return { text: `unknown policy "${parsed.raw}". ${POLICY_USAGE}`, exitCode: 2, isTextDisplayOnly: true }
  }

  if (S.bridgeState === 'starting') {
    await waitForBridgeReady($, 400)
  }
  if (S.sessionId === '') {
    S.sessionId = await $.session.id().catch(() => '')
    if (S.sessionId !== '') {
      S.sessionRef = sessionRef(S.sessionId)
    }
  }
  if (S.bridge === null || S.bridgeState !== 'connected' || S.sessionId === '') {
    return {
      text: `cannot update inbound policy: bridge is ${S.bridgeState}. Policy remains ${S.inboundPolicy}.`,
      exitCode: 1,
      isTextDisplayOnly: true,
    }
  }

  const resp = await bridgeRpc(
    $,
    'presence',
    {
      session_id: S.sessionId,
      inbound_policy: parsed.policy,
      owner_origin: 'composer',
    },
    POLICY_RPC_TIMEOUT_MS,
  )
  if (!resp.ok) {
    return {
      text: `failed to set inbound policy to ${parsed.policy}: ${resp.error ?? resp.code ?? 'broker rejected'}. Policy remains ${S.inboundPolicy}.`,
      exitCode: 1,
      isTextDisplayOnly: true,
    }
  }

  const sessObj =
    resp.result && typeof resp.result.session === 'object' && resp.result.session !== null
      ? (resp.result.session as { inbound_policy?: unknown })
      : undefined
  const confirmed = normalizeInboundPolicy(sessObj?.inbound_policy) ?? parsed.policy
  S.inboundPolicy = confirmed
  return { text: `inbound policy set to ${confirmed}.`, isTextDisplayOnly: true }
}

// ---------------------------------------------------------------------------
// Plugin registration

export const register: Register = (on) => {
  S = initialState()

  on('session.start', async ($, e, next) => {
    S.stopping = false
    S.cwd = e.cwd

    try {
      await $.command.register({
        name: 'intercom',
        description: 'Show LLM Intercom status, active peers, and pending messages',
        argumentHint: '[status | peers | inbox | help]',
        immediate: true,
      })
    } catch (error) {
      debug($, `/${COMMAND_STATUS} was not registered`, error)
    }

    try {
      await $.command.register({
        name: 'intercom-policy',
        description: 'Set the owner-only policy for inbound messages (allow, hold, refuse)',
        argumentHint: '<allow | hold | refuse>',
        immediate: true,
      })
    } catch (error) {
      debug($, `/${COMMAND_POLICY} was not registered`, error)
    }

    try {
      S.sessionId = await $.session.id().catch(() => '')
      if (S.sessionId !== '') {
        S.sessionRef = sessionRef(S.sessionId)
      }
      S.home = (await $.env.get('HOME').catch(() => undefined)) ?? ''
    } catch (error) {
      debug($, 'session identity lookup failed', error)
    }

    const started = await next(e)
    void startBridge($)
    return started
  })

  on('session.end', async ($, e, next) => {
    const rotating = e.reason === 'clear' || e.reason === 'resume'
    S.stopping = true
    const ended = await next(e)
    await stopBridge($)
    if (rotating) {
      S.bridgeGen += 1
      S.stopping = false
      S.sessionId = ''
      S.sessionRef = ''
      S.privacyFence = ''
      S.sessionToken = ''
      S.cwd = ''
      S.inboundPolicy = 'allow'
      S.peersCount = 0
      S.unreadCount = 0
      S.deliveryChain = Promise.resolve()
      S.bannerSentForSession = ''
      S.fencedBannerSentForSession = ''
      S.reconnectAttempt = 0
      S.activeTurnId = null
      S.isBusy = false
      S.abortedTurnIds.clear()
      S.hasPendingDeferred = false
      S.consecutiveDrains = 0
      S.pendingHumanTurn = false
      S.pendingIdleNotices = []
      const rotGen = S.bridgeGen
      try {
        S.reconnectTimer = $.clock.after(50, () => {
          S.reconnectTimer = null
          if (rotGen === S.bridgeGen && !S.stopping && S.bridge === null) {
            void startBridge($)
          }
        })
      } catch (error) {
        debug($, 'bridge restart after session rotation failed', error)
      }
    }
    return ended
  })

  on('prompt.submit', ($, e, next) => {
    if (e.origin.kind === 'composer') {
      S.consecutiveDrains = 0
      if (!S.bridge) S.pendingHumanTurn = true
      else void sendBridgeCmd($, { cmd: 'human_turn' })
    }
    if (
      S.sessionId !== '' &&
      S.bannerSentForSession !== S.sessionId &&
      e.command === undefined &&
      e.isMeta !== true
    ) {
      S.bannerSentForSession = S.sessionId
      if (S.privacyFence !== '' && S.sessionToken !== '') {
        S.fencedBannerSentForSession = S.sessionId
      }
      const banner = formatSessionBanner(S.sessionId, S.sessionRef, S.privacyFence, S.sessionToken)
      return next({ ...e, context: [...(e.context ?? []), banner] })
    }
    return next(e)
  }).catch(($, e, next) => next(e))

  on('turn.start', ($, e, next) => {
    if (e.agentId !== undefined) {
      return next(e)
    }
    S.activeTurnId = e.turnId
    S.isBusy = true
    void sendBridgeCmd($, { cmd: 'presence', status: 'busy' })
    return next(e)
  })

  on('turn.complete', ($, e, next) => {
    if (e.agentId !== undefined) {
      return next(e)
    }
    if (S.activeTurnId === null || S.activeTurnId === e.turnId) {
      S.activeTurnId = null
      S.isBusy = false
    }
    enqueueDelivery($, () => handleTurnComplete($, e.turnId))
    return next(e)
  })

  on('command.run', { command: 'intercom' }, async ($, e) => {
    try {
      return await runStatusCommand($, e.args)
    } catch (error) {
      return { text: `/${COMMAND_STATUS} failed: ${errText(error)}`, exitCode: 1, isTextDisplayOnly: true }
    }
  })

  on('command.run', { command: 'intercom-policy' }, async ($, e) => {
    try {
      return await runPolicyCommand($, e.args, e.origin.kind)
    } catch (error) {
      return { text: `/${COMMAND_POLICY} failed: ${errText(error)}`, exitCode: 1, isTextDisplayOnly: true }
    }
  })
}
