import type { Register } from 'claude-code'
import { intercomRows } from './lib/intercom'

export const register: Register = (on) => {
  // Claude skips the submitting plugin's own renderer to prevent re-entry.
  on('ui.render', {
    component: 'UserMessage', surface: 'terminal', props: { origin: { kind: 'plugin', name: 'llm-intercom' } },
  }, ($, e, next) => {
    const { origin, text, isExpanded } = e.props
    if (origin.kind !== 'plugin' || origin.name !== 'llm-intercom') return next(e)
    const rows = intercomRows(text)
    if (!rows) return next(e)
    const { Box, Text } = $.ui.resolve(e)
    return Box({
      flexDirection: 'column',
      children: rows.flatMap(({ heading, body }) => {
        const title = Text({ dimColor: true, wrap: 'truncate-end', children: heading })
        return isExpanded ? [title, Text({ children: body })] : [title]
      }),
    })
  })
}
