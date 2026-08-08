import type { CognitoAuthSession } from '@shrubbery/source/gateway'

import { grapevineApiBase, type GrapevineWebConfig } from './config.js'

export interface IdentityLink {
  readonly cognitoSub: string
  readonly cognitoEmail: string
  readonly zulipUserId: number
  readonly zulipApiEmail: string
  readonly linkedAtMs: number
}

export interface GrapevineTarget {
  readonly id: string
  readonly channel: string
  readonly topic: string
  readonly label: string
}

export interface GrapevineAgent {
  readonly zulipUserId: number
  readonly agentRef: string
  readonly label: string
}

export interface Bootstrap {
  readonly identity: {
    readonly cognitoSub: string
    readonly cognitoEmail: string
    readonly link: IdentityLink | null
  }
  readonly targets: readonly GrapevineTarget[]
  readonly agents: readonly GrapevineAgent[]
}

export interface ZulipMessage {
  readonly id: number
  readonly sender_id?: number
  readonly sender_full_name?: string
  readonly timestamp?: number
  readonly content?: string
}

export interface GrapevineClientPort {
  me(): Promise<Bootstrap>
  link(): Promise<{ readonly link: IdentityLink }>
  messages(targetId: string): Promise<readonly ZulipMessage[]>
  send(targetId: string, content: string, clientNonce: string): Promise<unknown>
}

export class GrapevineClient implements GrapevineClientPort {
  private readonly apiBase: string

  constructor(
    config: GrapevineWebConfig,
    private readonly auth: CognitoAuthSession,
    private readonly fetchImpl: typeof fetch = globalThis.fetch.bind(globalThis),
  ) {
    this.apiBase = grapevineApiBase(config)
  }

  me(): Promise<Bootstrap> {
    return this.request<Bootstrap>('GET', '/me')
  }

  link(): Promise<{ readonly link: IdentityLink }> {
    return this.request('POST', '/link')
  }

  async messages(targetId: string): Promise<readonly ZulipMessage[]> {
    const result = await this.request<{ readonly messages: readonly ZulipMessage[] }>(
      'GET',
      `/messages?targetId=${encodeURIComponent(targetId)}`,
    )
    return result.messages
  }

  send(targetId: string, content: string, clientNonce: string): Promise<unknown> {
    return this.request('POST', '/messages', { targetId, content, clientNonce })
  }

  private async request<T>(method: 'GET' | 'POST', path: string, body?: unknown): Promise<T> {
    await this.auth.whenReady()
    const token = this.auth.token()
    if (!token) throw new Error('Cognito sign-in is required')
    const response = await this.fetchImpl(`${this.apiBase}${path}`, {
      method,
      headers: {
        Accept: 'application/json',
        Authorization: `Bearer ${token}`,
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      cache: 'no-store',
    })
    const result = await response.json() as { readonly code?: string }
    if (!response.ok) throw new Error(result.code || `Grapevine request failed (${response.status})`)
    return result as T
  }
}
