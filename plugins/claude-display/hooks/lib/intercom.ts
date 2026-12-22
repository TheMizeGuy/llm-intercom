function printable(text: string): string {
  return text
    .replace(/\r\n?/g, '\n')
    .replace(/\x1b\[[0-?]*[ -/]*[@-~]/g, '')
    .replace(/\t/g, '  ')
    .replace(/[\x00-\x09\x0b-\x1f\x7f-\x9f\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]/g, '')
}

function decodeLabel(text: string): string {
  return printable(text.replace(/&quot;/g, '"').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&'))
    .replace(/\s+/g, ' ').trim()
}

const REPLY_HINT = '\n(This peer is waiting for a reply. Use intercom_send_message with ' +
  'to set to the from-session attribute and reply_to set to the message-id attribute.)'
const LAPSED_HINT = '\n(This was a question and its sender has stopped waiting. If an answer is still useful, use ' +
  'intercom_send_message with to set to the from-session attribute and reply_to set to the message-id attribute.)'
const END_MESSAGE = '\n</cross-session-message>'
const WAKE_LINE = new RegExp('^Intercom wake: (?:message from ((?:Claude Code|Codex|Antigravity|CLI|Intercom|Pi) ' +
  '\\[[a-f0-9]{6}\\])(, reply requested)?|(\\d+ messages?) (?:is|are) waiting)\\.$')
const STOPPED_TURN_NOTE =
  'A running turn was stopped for this. If no message is attached and no newer prompt has run since, continue the work that was stopped.'

type Row = { heading: string; body: string }

/** A wake carries no mail; the hook notice under it shows the message. Merged wakes are one line each. */
function wakeRows(text: string): Row[] | undefined {
  const rows: Row[] = []
  for (const line of text.split('\n')) {
    const last = rows[rows.length - 1]
    if (last && line === STOPPED_TURN_NOTE) {
      last.heading += ' · turn stopped'
      last.body += '\n' + line
      continue
    }
    const wake = WAKE_LINE.exec(line)
    if (!wake) return undefined
    const heading = wake[1] ? 'Message from ' + wake[1] + (wake[2] ? ' · reply requested' : '') : wake[3] + ' waiting'
    rows.push({ heading, body: line })
  }
  return rows
}

export function intercomRows(text: string): Row[] | undefined {
  if (text.startsWith('Intercom wake:')) return wakeRows(text)
  const rows: Row[] = []
  let rest = text
  while (rest.length > 0) {
    const lead = /^Another (Claude Code|Codex|Antigravity|CLI|Intercom|Pi) session sent a message(?: while you were working)?:\n/.exec(rest)
    if (!lead) return undefined
    const end = rest.indexOf('>\n', lead[0].length)
    if (end < 0) return undefined
    const tag = rest.slice(lead[0].length, end + 1)
    const start = /^<cross-session-message from="([^"<>\n]+ \[[a-f0-9]{6}\])" from-harness="[a-z-]+" /.exec(tag)
    if (!start || !/ nonce="[a-f0-9]{16}" untrusted="true">$/.test(tag)) return undefined
    const reply = / expects-reply="(true|false)" /.exec(tag)
    if (!reply || !/ message-id="[^"<>\n]+"/.test(tag)) return undefined
    const close = rest.indexOf(END_MESSAGE, end + 2)
    if (close < 0) return undefined
    const raw = rest.slice(end + 2, close)
    const notice = /^<peer-idle-notice [^<>\n]+>([^<>\n]+)<\\?\/peer-idle-notice>$/.exec(raw)
    const kind = / (?:late-)?reply-to="/.test(tag) ? 'Reply' : 'Message'
    const heading = kind + ' from ' + decodeLabel(start[1] ?? '') + ' (' + lead[1] + ')' +
      (reply[1] === 'true' ? ' · reply requested' : '')
    rows.push({ heading, body: notice ? decodeLabel(notice[1] ?? '') : printable(raw) })
    rest = rest.slice(close + END_MESSAGE.length)
    const hint = reply[1] === 'true' ? REPLY_HINT : LAPSED_HINT
    if (rest.startsWith(hint)) rest = rest.slice(hint.length)
    if (rest === '') break
    if (!rest.startsWith('\n\n') || rest.length === 2) return undefined
    rest = rest.slice(2)
  }
  return rows.length ? rows : undefined
}
