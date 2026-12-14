// Pure helpers for llm-intercom (no `$`, no non-relative imports).

export const PLUGIN = 'llm-intercom'
export const COMMAND_STATUS = 'intercom'
export const COMMAND_POLICY = 'intercom-policy'
// The bridge wraps a broker frame (up to 1 MiB) in an rpc_result envelope.
export const MAX_LINE_BYTES = 1024 * 1024 + 1024

export type MessagePriority = 'now' | 'next' | 'later'
export type InboundPolicy = 'allow' | 'hold' | 'refuse'
export type DeliveryAction = 'claim_and_submit' | 'abort_and_submit' | 'defer_to_post_tool' | 'defer_to_turn_end'

export type IntercomSessionSummary = {
  session_id?: string
  name?: string
  ref?: string
  harness?: string
  status?: string
  status_detail?: string
  model?: string
  cwd?: string
  repo_root?: string
  git_branch?: string
  delivery_tier?: string
  inbound_policy?: string
  privacy_fence?: string | null
  session_token?: string | null
}

export type IntercomMessageSummary = {
  message_id?: string
  from_session?: string
  from_name?: string
  from_harness?: string
  priority?: string
  state?: string
  no_wake?: boolean
  summary?: string
  text?: string
}

export type BridgeReadyFrame = {
  event: 'ready'
  session?: IntercomSessionSummary
}

export type BridgeBadgeFrame = {
  event: 'badge'
  peers: number
  unread: number
}

export type BridgeDeliverFrame = {
  event: 'deliver'
  message: IntercomMessageSummary
  sender?: IntercomSessionSummary
}

export type BridgePeerIdleNoticeFrame = {
  event: 'peer_idle_notice'
  target_session: string
  target_name?: string
  target_harness?: string
  orig_msg_id?: string
  message_id?: string
}

export type BridgePeerMessageStatusFrame = {
  event: 'peer_message_status'
  message_id?: string
  status?: string
  detail?: string
  session_id?: string
}

export type BridgeMessageControlFrame = {
  event: 'message_control'
  action?: string
  message_id?: string
  superseded_by?: string
  detail?: string
}

export type BridgeRpcResultFrame = {
  event: 'rpc_result'
  req_id: string
  ok: boolean
  result?: Record<string, unknown>
  code?: string
  error?: string
}

export type BridgeReplacedFrame = {
  event: 'replaced'
}

export type BridgeFrame =
  | BridgeReadyFrame
  | { event: 'offline' }
  | BridgeBadgeFrame
  | BridgeDeliverFrame
  | BridgePeerIdleNoticeFrame
  | BridgePeerMessageStatusFrame
  | BridgeMessageControlFrame
  | BridgeRpcResultFrame
  | BridgeReplacedFrame

export type BridgePresenceCmd = {
  cmd: 'presence'
  status?: 'idle' | 'busy'
  status_detail?: string
  name?: string
  model?: string
  inbound_policy?: InboundPolicy
  owner_origin?: string
  cwd?: string
  permission_mode?: string
}

export type BridgeHumanTurnCmd = {
  cmd: 'human_turn'
}

export type BridgeRpcCmd = {
  cmd: 'rpc'
  req_id: string
  op: string
  payload: Record<string, unknown>
  timeout?: number
}

export type BridgeShutdownCmd = {
  cmd: 'shutdown'
}

export type BridgeCmd = BridgePresenceCmd | BridgeHumanTurnCmd | BridgeRpcCmd | BridgeShutdownCmd

export type IntercomCommand =
  | { verb: 'status' }
  | { verb: 'peers' }
  | { verb: 'inbox' }
  | { verb: 'help' }
  | { verb: 'bad'; raw: string }

export type PolicyCommand =
  | { verb: 'status' }
  | { verb: 'set'; policy: InboundPolicy }
  | { verb: 'bad'; raw: string }

export const INTERCOM_USAGE =
  `usage: /${COMMAND_STATUS} [status | peers | inbox | help]; /${COMMAND_POLICY} <allow|hold|refuse> (owner-only)`

export const POLICY_USAGE =
  `usage: /${COMMAND_POLICY} <allow|hold|refuse>`

// ---------------------------------------------------------------------------
// NDJSON framing for claude_bridge.py

export function encodeBridgeCmd(cmd: BridgeCmd): string {
  return `${JSON.stringify(cmd)}\n`
}

/**
 * Splits incoming stdout text chunks into complete NDJSON lines plus the trailing
 * incomplete remainder. Caps runaway unterminated lines at MAX_LINE_BYTES.
 */
export function splitNdjsonChunk(carry: string, chunk: string): { lines: string[]; rest: string } {
  const combined = carry + chunk
  const parts = combined.split('\n')
  const rawRest = parts.pop() ?? ''
  const rest = rawRest.length > MAX_LINE_BYTES ? '' : rawRest
  const lines: string[] = []
  for (const part of parts) {
    const trimmed = part.trim()
    if (trimmed !== '' && trimmed.length <= MAX_LINE_BYTES) {
      lines.push(trimmed)
    }
  }
  return { lines, rest }
}

/** Parses one NDJSON line emitted by claude_bridge.py, or undefined on noise/malformed JSON. */
export function parseBridgeFrame(line: string): BridgeFrame | undefined {
  let raw: unknown
  try {
    raw = JSON.parse(line)
  } catch {
    return undefined
  }
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    return undefined
  }
  const obj = raw as Record<string, unknown>
  const ev = obj.event
  if (typeof ev !== 'string') {
    return undefined
  }
  switch (ev) {
    case 'ready':
      return {
        event: 'ready',
        session: isRecord(obj.session) ? (obj.session as IntercomSessionSummary) : undefined,
      }
    case 'badge':
      return {
        event: 'badge',
        peers: asNonNegInt(obj.peers),
        unread: asNonNegInt(obj.unread),
      }
    case 'deliver':
      if (!isRecord(obj.message)) return undefined
      return {
        event: 'deliver',
        message: obj.message as IntercomMessageSummary,
        sender: isRecord(obj.sender) ? (obj.sender as IntercomSessionSummary) : undefined,
      }
    case 'peer_idle_notice':
      if (typeof obj.target_session !== 'string' || obj.target_session === '') return undefined
      return {
        event: 'peer_idle_notice',
        target_session: obj.target_session,
        target_name: typeof obj.target_name === 'string' ? obj.target_name : undefined,
        target_harness: typeof obj.target_harness === 'string' ? obj.target_harness : undefined,
        orig_msg_id: typeof obj.orig_msg_id === 'string' ? obj.orig_msg_id : undefined,
        message_id: typeof obj.message_id === 'string' ? obj.message_id : undefined,
      }
    case 'peer_message_status':
      return {
        event: 'peer_message_status',
        message_id: typeof obj.message_id === 'string' ? obj.message_id : undefined,
        status: typeof obj.status === 'string' ? obj.status : undefined,
        detail: typeof obj.detail === 'string' ? obj.detail : undefined,
        session_id: typeof obj.session_id === 'string' ? obj.session_id : undefined,
      }
    case 'message_control':
      return {
        event: 'message_control',
        action: typeof obj.action === 'string' ? obj.action : undefined,
        message_id: typeof obj.message_id === 'string' ? obj.message_id : undefined,
        superseded_by: typeof obj.superseded_by === 'string' ? obj.superseded_by : undefined,
        detail: typeof obj.detail === 'string' ? obj.detail : undefined,
      }
    case 'rpc_result':
      if (typeof obj.req_id !== 'string' || obj.req_id === '') return undefined
      return {
        event: 'rpc_result',
        req_id: obj.req_id,
        ok: obj.ok === true,
        result: isRecord(obj.result) ? obj.result : undefined,
        code: typeof obj.code === 'string' ? obj.code : undefined,
        error: typeof obj.error === 'string' ? obj.error : undefined,
      }
    case 'replaced':
      return { event: 'replaced' }
    case 'offline':
      return { event: 'offline' }
    default:
      return undefined
  }
}

// ---------------------------------------------------------------------------
// Inbound delivery priority routing

export function normalizePriority(raw: unknown): MessagePriority {
  if (raw === 'now' || raw === 'next' || raw === 'later') {
    return raw
  }
  return 'next'
}

export function normalizeInboundPolicy(raw: unknown): InboundPolicy | undefined {
  if (raw === 'allow' || raw === 'hold' || raw === 'refuse') {
    return raw
  }
  return undefined
}

/**
 * Decides how an inbound `deliver` event is handled based on session busyness and priority:
 * - idle -> claim immediately and wake via $.prompt.submit
 * - busy + now -> claim, abort running turn, and submit immediately
 * - busy + next -> leave for PostToolUse drain_next.py (and turn.complete fallback)
 * - busy + later -> defer until turn.complete
 */
export function decideDeliveryAction(isBusy: boolean, priority: MessagePriority): DeliveryAction {
  if (!isBusy) {
    return 'claim_and_submit'
  }
  if (priority === 'now') {
    return 'abort_and_submit'
  }
  if (priority === 'later') {
    return 'defer_to_turn_end'
  }
  return 'defer_to_post_tool'
}

// ---------------------------------------------------------------------------
// Slash command parsers

export function parseIntercomArgs(args: string): IntercomCommand {
  const trimmed = args.trim()
  if (trimmed === '') {
    return { verb: 'status' }
  }
  const parts = trimmed.split(/\s+/)
  const first = (parts[0] ?? '').toLowerCase()
  if (parts.length === 1) {
    if (first === 'status') return { verb: 'status' }
    if (first === 'peers' || first === 'list') return { verb: 'peers' }
    if (first === 'inbox') return { verb: 'inbox' }
    if (first === 'help' || first === '-h' || first === '--help') return { verb: 'help' }
  }
  return { verb: 'bad', raw: trimmed }
}

export function parsePolicyArgs(args: string): PolicyCommand {
  const trimmed = args.trim()
  if (trimmed === '' || trimmed.toLowerCase() === 'status') {
    return { verb: 'status' }
  }
  const parts = trimmed.split(/\s+/)
  if (parts.length === 1) {
    const policy = normalizeInboundPolicy((parts[0] ?? '').toLowerCase())
    if (policy !== undefined) {
      return { verb: 'set', policy }
    }
  }
  return { verb: 'bad', raw: trimmed }
}

// ---------------------------------------------------------------------------
// Pure SHA-256 session ref (matches protocol.py: sha256(session_id).hexdigest()[:6])

const SHA256_K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]

function rotr(x: number, n: number): number {
  return (x >>> n) | (x << (32 - n))
}

function utf8Bytes(text: string): number[] {
  const out: number[] = []
  for (let i = 0; i < text.length; i++) {
    let cp = text.charCodeAt(i)
    if (cp >= 0xd800 && cp <= 0xdbff && i + 1 < text.length) {
      const lo = text.charCodeAt(i + 1)
      if (lo >= 0xdc00 && lo <= 0xdfff) {
        cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00)
        i += 1
      }
    }
    if (cp < 0x80) {
      out.push(cp)
    } else if (cp < 0x800) {
      out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f))
    } else if (cp < 0x10000) {
      out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f))
    } else {
      out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f))
    }
  }
  return out
}

export function sessionRef(sessionId: string): string {
  const bytes = utf8Bytes(sessionId)
  const bitLen = bytes.length * 8
  bytes.push(0x80)
  while (bytes.length % 64 !== 56) {
    bytes.push(0)
  }
  const hi = Math.floor(bitLen / 0x100000000)
  const lo = bitLen >>> 0
  bytes.push(
    (hi >>> 24) & 0xff, (hi >>> 16) & 0xff, (hi >>> 8) & 0xff, hi & 0xff,
    (lo >>> 24) & 0xff, (lo >>> 16) & 0xff, (lo >>> 8) & 0xff, lo & 0xff,
  )

  let h0 = 0x6a09e667
  let h1 = 0xbb67ae85
  let h2 = 0x3c6ef372
  let h3 = 0xa54ff53a
  let h4 = 0x510e527f
  let h5 = 0x9b05688c
  let h6 = 0x1f83d9ab
  let h7 = 0x5be0cd19
  const w = new Array<number>(64)

  for (let off = 0; off < bytes.length; off += 64) {
    for (let i = 0; i < 16; i++) {
      const j = off + i * 4
      w[i] = (((bytes[j] ?? 0) << 24) | ((bytes[j + 1] ?? 0) << 16) | ((bytes[j + 2] ?? 0) << 8) | (bytes[j + 3] ?? 0)) >>> 0
    }
    for (let i = 16; i < 64; i++) {
      const w15 = w[i - 15] ?? 0
      const w2 = w[i - 2] ?? 0
      const s0 = rotr(w15, 7) ^ rotr(w15, 18) ^ (w15 >>> 3)
      const s1 = rotr(w2, 17) ^ rotr(w2, 19) ^ (w2 >>> 10)
      w[i] = (((w[i - 16] ?? 0) + s0 + (w[i - 7] ?? 0) + s1) >>> 0)
    }
    let a = h0
    let b = h1
    let c = h2
    let d = h3
    let e = h4
    let f = h5
    let g = h6
    let h = h7
    for (let i = 0; i < 64; i++) {
      const s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)
      const ch = (e & f) ^ (~e & g)
      const t1 = (h + s1 + ch + (SHA256_K[i] ?? 0) + (w[i] ?? 0)) >>> 0
      const s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)
      const maj = (a & b) ^ (a & c) ^ (b & c)
      const t2 = (s0 + maj) >>> 0
      h = g
      g = f
      f = e
      e = (d + t1) >>> 0
      d = c
      c = b
      b = a
      a = (t1 + t2) >>> 0
    }
    h0 = (h0 + a) >>> 0
    h1 = (h1 + b) >>> 0
    h2 = (h2 + c) >>> 0
    h3 = (h3 + d) >>> 0
    h4 = (h4 + e) >>> 0
    h5 = (h5 + f) >>> 0
    h6 = (h6 + g) >>> 0
    h7 = (h7 + h) >>> 0
  }

  return h0.toString(16).padStart(8, '0').slice(0, 6)
}

// ---------------------------------------------------------------------------
// Formatting helpers

function sanitizeAttr(value: string, maxLen = 128): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/"/g, '&quot;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/[\r\n]+/g, ' ')
    .slice(0, maxLen)
}

export function extractClaimedIds(result: Record<string, unknown>, fallbackId?: string): string[] {
  const ids: string[] = []
  if (Array.isArray(result.messages)) {
    for (const item of result.messages) {
      if (isRecord(item) && typeof item.message_id === 'string' && item.message_id !== '') {
        ids.push(item.message_id)
      }
    }
  }
  if (ids.length === 0 && fallbackId && fallbackId !== '') {
    ids.push(fallbackId)
  }
  return ids
}

export function formatSessionBanner(
  sessionId: string,
  ref?: string,
  privacyFence?: string,
  sessionToken?: string,
): string {
  const shortRef = ref && ref !== '' ? ref : sessionRef(sessionId)
  const base = `[intercom] session=${sessionId} ref=${shortRef} harness=claude`
  if (privacyFence && privacyFence !== '' && sessionToken && sessionToken !== '') {
    return `${base} fence=${privacyFence} token=${sessionToken}`
  }
  return base
}

export function formatIdleNotice(frame: BridgePeerIdleNoticeFrame): string {
  const sid = frame.target_session
  const ref = sessionRef(sid)
  const label = sanitizeAttr(frame.target_name && frame.target_name !== '' ? frame.target_name : sid.slice(0, 12), 80)
  const harness = sanitizeAttr(frame.target_harness && frame.target_harness !== '' ? frame.target_harness : 'peer', 16)
  const origAttr = frame.orig_msg_id ? ` orig-msg-id="${sanitizeAttr(frame.orig_msg_id, 64)}"` : ''
  return (
    `<peer-idle-notice peer="${label} [${ref}]" harness="${harness}" session="${sanitizeAttr(sid, 80)}"${origAttr}>` +
    `Peer ${label} [${ref}] (${harness}) is now idle.` +
    `</peer-idle-notice>`
  )
}

export type StatusView = {
  sessionId: string
  sessionRef: string
  bridgeState: 'connected' | 'starting' | 'disconnected'
  inboundPolicy: InboundPolicy
  peersCount: number
  unreadCount: number
  peers?: readonly IntercomSessionSummary[]
  note?: string
}

export function formatStatusText(view: StatusView): string {
  const sidLabel = view.sessionId ? `${view.sessionId.slice(0, 12)} [${view.sessionRef}]` : 'unbound'
  const head =
    `bridge=${view.bridgeState}, session=${sidLabel}, policy=${view.inboundPolicy}, ` +
    `peers=${view.peersCount}, unread=${view.unreadCount}`
  const lines = [head]
  if (view.note) {
    lines.push(view.note)
  }
  if (view.peers && view.peers.length > 0) {
    for (const p of view.peers.slice(0, 10)) {
      lines.push(formatPeerLine(p))
    }
    if (view.peers.length > 10) {
      lines.push(`+${view.peers.length - 10} more peers`)
    }
  }
  return lines.join('\n')
}

export function formatPeerLine(p: IntercomSessionSummary): string {
  const sid = p.session_id ?? ''
  const name = p.name && p.name !== '' ? p.name : sid.slice(0, 12) || 'unknown'
  const ref = p.ref && p.ref !== '' ? p.ref : sid ? sessionRef(sid) : '------'
  const harness = p.harness || 'other'
  const status = p.status_detail ? `${p.status || 'idle'}:${p.status_detail}` : (p.status || 'idle')
  const parts = [`- ${name} [${ref}]`, `harness=${harness}`, `status=${status}`]
  if (p.model) parts.push(`model=${p.model}`)
  const loc = peerLocation(p)
  if (loc) parts.push(`loc=${loc}`)
  return parts.join(' | ')
}

export function formatPeersText(peers: readonly IntercomSessionSummary[], selfSessionId: string): string {
  const others = peers.filter((p) => p.session_id !== selfSessionId)
  if (others.length === 0) {
    return 'no other active peers.'
  }
  return [`${others.length} active peer${others.length === 1 ? '' : 's'}:`, ...others.map(formatPeerLine)].join('\n')
}

export function formatInboxText(messages: readonly IntercomMessageSummary[]): string {
  if (messages.length === 0) {
    return 'inbox empty.'
  }
  const lines = [`${messages.length} pending message${messages.length === 1 ? '' : 's'}:`]
  for (const m of messages.slice(0, 15)) {
    const id = m.message_id || '?'
    const prio = normalizePriority(m.priority)
    const state = m.state || 'queued'
    const from = m.from_name || (m.from_session ? m.from_session.slice(0, 12) : 'peer')
    const harness = m.from_harness || 'peer'
    const preview = (m.summary || m.text || '').replace(/\s+/g, ' ').trim().slice(0, 72)
    lines.push(`- ${id} [${prio}/${state}] from ${from} (${harness}): ${preview}`)
  }
  return lines.join('\n')
}

export function formatToolResult(op: string, ok: boolean, result?: Record<string, unknown>, error?: string): string {
  if (!ok) {
    return `${PLUGIN} [${op}] error: ${error || 'unknown error'}`
  }
  if (!result) {
    return `${PLUGIN} [${op}]: ok`
  }
  if (typeof result.formatted_block === 'string' && result.formatted_block.trim() !== '') {
    return result.formatted_block
  }
  return JSON.stringify(result)
}

function peerLocation(p: IntercomSessionSummary): string {
  const repo = p.repo_root ? p.repo_root.replace(/\/+$/, '').split('/').pop() ?? '' : ''
  if (repo && p.git_branch) return `${repo}@${p.git_branch}`
  if (repo) return repo
  return p.cwd ?? ''
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v)
}

function asNonNegInt(v: unknown): number {
  return typeof v === 'number' && Number.isFinite(v) && v > 0 ? Math.floor(v) : 0
}
