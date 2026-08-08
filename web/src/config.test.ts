import { describe, expect, it } from 'vitest'
import type { CognitoAuthSession } from '@shrubbery/source/gateway'

import { grapevineApiBase, resolveConfig } from './config.js'
import type { GrapevineClient } from './client.js'
import { GrapevineApp } from './grapevine-app.js'
import { agentMention } from './grapevine-composer.js'
import { createDemoBindings } from './demo.js'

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

  it('binds Cognito when main assigns the session after the element connects', async () => {
    const app = new GrapevineApp()
    document.body.append(app)
    await app.updateComplete
    expect(app.shadowRoot?.textContent).toContain('restoring identity')

    app.client = {} as GrapevineClient
    app.authSession = {
      snapshot: () => ({ status: 'anonymous' }),
      onChange: () => () => undefined,
      whenReady: async () => undefined,
    } as unknown as CognitoAuthSession
    await app.updateComplete
    await new Promise(resolve => setTimeout(resolve, 0))
    await app.updateComplete

    expect(app.shadowRoot?.textContent).toContain('Enter with your Sophia identity')
    app.remove()
  })

  it('round-trips local preview messages without a network service', async () => {
    const demo = createDemoBindings()
    expect(demo.auth.snapshot().status).toBe('authenticated')

    await demo.client.send('garden', 'A local preview message.', 'preview_nonce')
    const messages = await demo.client.messages('garden')

    expect(messages.at(-1)?.content).toBe('A local preview message.')
  })
})
