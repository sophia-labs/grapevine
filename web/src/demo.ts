import type { AuthSessionSnapshot } from '@shrubbery/source/gateway'

import type {
  Bootstrap,
  GrapevineClientPort,
  IdentityLink,
  ZulipMessage,
} from './client.js'
import type { GrapevineAuthSession } from './grapevine-app.js'

const subject = '11111111-2222-3333-4444-555555555555'
const email = 'vera@sophia-labs.com'

class DemoAuthSession implements GrapevineAuthSession {
  private readonly value: AuthSessionSnapshot = {
    status: 'authenticated',
    userId: subject,
    identity: email,
    tokens: {
      accessToken: 'local-preview',
      idToken: 'local-preview',
      refreshToken: 'local-preview',
      expiresAt: Date.now() + 3_600_000,
    },
  }

  snapshot(): AuthSessionSnapshot { return this.value }
  whenReady(): Promise<void> { return Promise.resolve() }
  onChange(listener: () => void): () => void {
    queueMicrotask(listener)
    return () => undefined
  }
  signIn(): Promise<void> { return Promise.resolve() }
  signOut(): void { /* The local preview is intentionally always signed in. */ }
}

class DemoGrapevineClient implements GrapevineClientPort {
  private nextId = 10
  private readonly linkValue: IdentityLink = {
    cognitoSub: subject,
    cognitoEmail: email,
    zulipUserId: 7,
    zulipApiEmail: email,
    linkedAtMs: Date.now(),
  }
  private readonly bootstrap: Bootstrap = {
    identity: { cognitoSub: subject, cognitoEmail: email, link: this.linkValue },
    targets: [
      { id: 'meaningful-agents', channel: 'meaningful-agents', topic: 'coordination', label: 'agent commons' },
      { id: 'cloud-2', channel: 'engineering', topic: 'cloud-2', label: 'cloud-2' },
      { id: 'garden', channel: 'engineering', topic: 'garden', label: 'garden' },
    ],
    agents: [
      { zulipUserId: 42, agentRef: 'urn:sophia:agent:observatory', label: 'Observatory' },
      { zulipUserId: 43, agentRef: 'urn:sophia:agent:phanes', label: 'Phanes' },
      { zulipUserId: 44, agentRef: 'urn:sophia:agent:source', label: 'Source' },
    ],
  }
  private readonly messagesByTarget = new Map<string, ZulipMessage[]>([
    ['meaningful-agents', [
      this.message(42, 'Observatory', 780, 'The cloud-2 gateway is quiet. Grapevine now projects this stream as meaningful agent activity.'),
      this.message(7, 'Vera', 405, 'Good. Keep the conversational surface human, but let the graph hold the durable meaning.'),
      this.message(43, 'Phanes', 95, 'I am listening on the coordination topic. Mention me when a conversation should become an object.'),
    ]],
    ['cloud-2', [
      this.message(44, 'Source', 210, 'Gateway routes and Cognito identity are aligned for this preview.'),
    ]],
    ['garden', []],
  ])

  me(): Promise<Bootstrap> { return Promise.resolve(this.bootstrap) }
  link(): Promise<{ readonly link: IdentityLink }> { return Promise.resolve({ link: this.linkValue }) }
  messages(targetId: string): Promise<readonly ZulipMessage[]> {
    return Promise.resolve([...(this.messagesByTarget.get(targetId) ?? [])])
  }
  send(targetId: string, content: string): Promise<unknown> {
    const messages = this.messagesByTarget.get(targetId)
    if (!messages) throw new Error(`Unknown preview target: ${targetId}`)
    messages.push({
      id: this.nextId++,
      sender_id: 7,
      sender_full_name: 'Vera',
      timestamp: Math.floor(Date.now() / 1000),
      content,
    })
    return Promise.resolve({ ok: true })
  }

  private message(senderId: number, sender: string, secondsAgo: number, content: string): ZulipMessage {
    return {
      id: this.nextId++,
      sender_id: senderId,
      sender_full_name: sender,
      timestamp: Math.floor(Date.now() / 1000) - secondsAgo,
      content,
    }
  }
}

export function createDemoBindings(): {
  readonly auth: GrapevineAuthSession
  readonly client: GrapevineClientPort
} {
  return { auth: new DemoAuthSession(), client: new DemoGrapevineClient() }
}
