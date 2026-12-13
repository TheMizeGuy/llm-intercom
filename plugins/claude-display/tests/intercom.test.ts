import { describe, expect, test } from 'claude-code/testing'

const PLUGIN = 'llm-intercom'

describe('Intercom transcript rows', () => {
  const message = 'Another Codex session sent a message while you were working:\n' +
    '<cross-session-message from="API &amp; DB [a1b2c3]" from-harness="codex" from-session="abc" from-name="API &amp; DB" ' +
    'from-mode="unknown" message-id="msg-one" priority="now" expects-reply="true" hop-chain="abc" nonce="0123456789abcdef" untrusted="true">\n' +
    'First line\n\x1b[31mSecond\x1b[0m line\u202e\n</cross-session-message>\n' +
    '(This peer is waiting for a reply. Use intercom_send_message with to set to the from-session attribute and reply_to set to the message-id attribute.)'

  test('terminal shows dim sender rows and expands each body without changing prompt text', async ($) => {
    const second = message.replace('Codex', 'Antigravity').replace('codex', 'agy').replace('API &amp; DB', 'Ops')
    const props = { origin: { kind: 'plugin', name: PLUGIN } as const, text: message + '\n\n' + second, isExpanded: false }
    const row = await $.ui.mount({ plugin: 'llm-intercom-display', component: 'UserMessage', surface: 'terminal', props })
    expect(await row.keepsBeneath()).toBe(false)
    expect(await row.find({ type: 'Text', text: 'Message from API & DB [a1b2c3] (Codex) · reply requested' })).toBeDefined()
    expect(await row.find({ type: 'Text', text: /Ops .*Antigravity/ })).toBeDefined()
    expect(await row.find({ type: 'Text', text: /First line/ })).toBeUndefined()
    await row.redraw({ ...props, text: message, isExpanded: true })
    expect(await row.find({ type: 'Text', text: 'First line\nSecond line' })).toBeDefined()
    expect(await row.find({ type: 'Text', text: /cross-session-message|nonce=|intercom_send_message/ })).toBeUndefined()
    const idle = '<peer-idle-notice peer="Ops [abc123]" harness="agy" session="s" untrusted="true">Peer Ops is now idle.<\\/peer-idle-notice>'
    const notice = message.replace(/First line[\s\S]*?\n<\/cross-session-message>/, idle + '\n</cross-session-message>')
    await row.redraw({ ...props, text: notice, isExpanded: true })
    expect(await row.find({ type: 'Text', text: 'Peer Ops is now idle.' })).toBeDefined()
    expect(await row.find({ type: 'Text', text: /peer-idle-notice/ })).toBeUndefined()
    expect(props.text).toContain('<cross-session-message')
    await row.unmount()
  })

  test('composer, other plugin, malformed and unrelated rows keep the engine renderer', async ($) => {
    const props = { origin: { kind: 'composer' } as const, text: message, isExpanded: false }
    const row = await $.ui.mount({ plugin: 'llm-intercom-display', component: 'UserMessage', surface: 'terminal', props })
    expect(await row.keepsBeneath()).toBe(true)
    await row.redraw({ ...props, origin: { kind: 'plugin', name: 'other' } })
    expect(await row.keepsBeneath()).toBe(true)
    for (const text of [message.slice(0, -200), message + ' extra', 'unrelated']) {
      await row.redraw({ ...props, origin: { kind: 'plugin', name: PLUGIN }, text })
      expect(await row.keepsBeneath()).toBe(true)
    }
    await row.unmount()
  })
})
