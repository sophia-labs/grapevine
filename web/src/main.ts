import '@shrubbery/tokens/tokens.css'

import { createCognitoAuthSession } from '@shrubbery/source/gateway'

import './grapevine-app.js'
import type { GrapevineApp } from './grapevine-app.js'

async function start(): Promise<void> {
  const app = document.querySelector<GrapevineApp>('grapevine-app')
  if (!app) throw new Error('Grapevine app host is missing')

  const live = new URLSearchParams(window.location.search).get('live') === '1'
  if (import.meta.env.DEV && !live) {
    const { createDemoBindings } = await import('./demo.js')
    const demo = createDemoBindings()
    app.demo = true
    app.authSession = demo.auth
    app.client = demo.client
    return
  }

  const [{ GrapevineClient }, { resolveConfig }] = await Promise.all([
    import('./client.js'),
    import('./config.js'),
  ])
  const config = resolveConfig({
    VITE_GATEWAY_BASE_URL: import.meta.env.VITE_GATEWAY_BASE_URL,
    VITE_COGNITO_REGION: import.meta.env.VITE_COGNITO_REGION,
    VITE_COGNITO_CLIENT_ID: import.meta.env.VITE_COGNITO_CLIENT_ID,
    VITE_COGNITO_USER_POOL_ID: import.meta.env.VITE_COGNITO_USER_POOL_ID,
    VITE_GRAPEVINE_GRAPH_OWNER: import.meta.env.VITE_GRAPEVINE_GRAPH_OWNER,
    VITE_GRAPEVINE_GRAPH_ID: import.meta.env.VITE_GRAPEVINE_GRAPH_ID,
  })
  const auth = createCognitoAuthSession({ config: config.cognito })
  app.authSession = auth
  app.client = new GrapevineClient(config, auth)
  const stopRefresh = auth.startAutoRefresh({
    onError: error => console.error('[grapevine] Cognito refresh failed; retrying', error),
  })
  window.addEventListener('pagehide', stopRefresh, { once: true })
}

void start().catch(error => console.error('[grapevine] startup failed', error))
