import { describe, expect, it } from 'vitest'

import { grapevineApiBase, resolveConfig } from './config.js'
import { agentMention } from './grapevine-composer.js'

describe('Grapevine browser binding', () => {
  it('binds the exact owner-scoped cloud-2 API path', () => {
    const config = resolveConfig({
      VITE_GATEWAY_BASE_URL: 'https://api.canary.sophia-labs.com/',
      VITE_COGNITO_CLIENT_ID: 'client-1',
      VITE_GRAPEVINE_GRAPH_OWNER: 'user:owner-1',
      VITE_GRAPEVINE_GRAPH_ID: 'grapevine',
    })
    expect(grapevineApiBase(config)).toBe(
      'https://api.canary.sophia-labs.com/o/user%3Aowner-1/g/grapevine/grapevine/api/v1',
    )
  })

  it('adapts an Agent binding to canonical Zulip mention markup', () => {
    expect(agentMention({ zulipUserId: 42, agentRef: 'urn:sophia:agent:sophia', label: 'Sophia' }))
      .toBe('@**Sophia|42**')
  })
})
