import type { AuthSessionSnapshot } from '@shrubbery/source/gateway'
import type { HojaComposerDetail } from '@shrubbery/hoja'
import { LitElement, type PropertyValues, css, html, nothing } from 'lit'
import { customElement, property, state } from 'lit/decorators.js'

import type { Bootstrap, GrapevineClientPort, GrapevineTarget, ZulipMessage } from './client.js'
import './grapevine-composer.js'

export interface GrapevineAuthSession {
  snapshot(): AuthSessionSnapshot
  whenReady(): Promise<void>
  onChange(listener: () => void): () => void
  signIn(identity: string, password: string): Promise<unknown>
  signOut(): Promise<void> | void
}

@customElement('grapevine-app')
export class GrapevineApp extends LitElement {
  @property({ attribute: false }) authSession!: GrapevineAuthSession
  @property({ attribute: false }) client!: GrapevineClientPort
  @property({ type: Boolean }) demo = false

  @state() private auth: AuthSessionSnapshot | null = null
  @state() private bootstrap: Bootstrap | null = null
  @state() private messages: readonly ZulipMessage[] = []
  @state() private activeTarget = ''
  @state() private draft = ''
  @state() private busy = false
  @state() private error = ''
  @state() private identity = ''
  @state() private password = ''

  private stopAuth?: () => void
  private boundAuth?: GrapevineAuthSession

  connectedCallback(): void {
    super.connectedCallback()
    this.bindAuth()
  }

  protected updated(changed: PropertyValues<this>): void {
    if (changed.has('authSession')) this.bindAuth()
  }

  private bindAuth(): void {
    if (!this.isConnected || !this.authSession || this.boundAuth === this.authSession) return
    this.stopAuth?.()
    const session = this.authSession
    this.boundAuth = session
    const update = () => {
      this.auth = session.snapshot()
      if (this.auth.status === 'authenticated' && this.client) void this.load()
      else {
        this.bootstrap = null
        this.messages = []
      }
    }
    this.stopAuth = session.onChange(update)
    void session.whenReady().then(update).catch(error => {
      this.error = error instanceof Error ? error.message : String(error)
    })
  }

  disconnectedCallback(): void {
    this.stopAuth?.()
    this.stopAuth = undefined
    this.boundAuth = undefined
    super.disconnectedCallback()
  }

  private async perform(action: () => Promise<void>): Promise<void> {
    if (this.busy) return
    this.busy = true
    this.error = ''
    try { await action() } catch (error) {
      this.error = error instanceof Error ? error.message : String(error)
    } finally { this.busy = false }
  }

  private async load(): Promise<void> {
    await this.perform(async () => {
      this.bootstrap = await this.client.me()
      const target = this.target()
      if (target && this.bootstrap.identity.link) {
        this.messages = await this.client.messages(target.id)
      }
    })
  }

  private target(): GrapevineTarget | undefined {
    const targets = this.bootstrap?.targets ?? []
    return targets.find(target => target.id === this.activeTarget) ?? targets[0]
  }

  private async signIn(event: SubmitEvent): Promise<void> {
    event.preventDefault()
    await this.perform(async () => {
      await this.authSession.signIn(this.identity, this.password)
    })
  }

  private async link(): Promise<void> {
    await this.perform(async () => {
      await this.client.link()
      this.bootstrap = await this.client.me()
      const target = this.target()
      if (target) this.messages = await this.client.messages(target.id)
    })
  }

  private async selectTarget(target: GrapevineTarget): Promise<void> {
    this.activeTarget = target.id
    this.draft = ''
    if (this.bootstrap?.identity.link) {
      await this.perform(async () => { this.messages = await this.client.messages(target.id) })
    }
  }

  private async submit(detail: HojaComposerDetail): Promise<void> {
    const target = this.target()
    if (!target || detail.isEmpty) return
    await this.perform(async () => {
      const nonce = crypto.randomUUID().replaceAll('-', '_')
      await this.client.send(target.id, detail.value, nonce)
      this.draft = ''
      this.messages = await this.client.messages(target.id)
    })
  }

  protected render() {
    if (!this.auth || this.auth.status === 'restoring') return html`<main class="center">restoring identity…</main>`
    if (this.auth.status !== 'authenticated') return this.renderSignIn()
    const link = this.bootstrap?.identity.link
    const target = this.target()
    return html`
      <header><div><p>${this.demo ? 'Sophia · local preview' : 'Sophia · cloud-2'}</p><h1>Grapevine</h1></div>${this.demo
        ? html`<span class="preview">fixture data</span>`
        : html`<button class="quiet" @click=${() => this.authSession.signOut()}>sign out</button>`}</header>
      <main>
        ${this.error ? html`<p class="error" role="alert">${this.error}</p>` : nothing}
        ${!this.bootstrap ? html`<p>opening the conversation edge…</p>` : !link ? html`
          <section class="link-card">
            <span class="sigil" aria-hidden="true">⌁</span>
            <div><h2>Link your Zulip voice</h2><p>Your verified Cognito email will be matched to the same Zulip account. Grapevine keeps the link, never the user API key.</p></div>
            <button ?disabled=${this.busy} @click=${this.link}>link account</button>
          </section>
        ` : html`
          <nav aria-label="Conversation targets">${this.bootstrap.targets.map(candidate => html`
            <button class=${candidate.id === target?.id ? 'active' : ''} @click=${() => this.selectTarget(candidate)}>${candidate.label}</button>
          `)}</nav>
          <section class="thread" aria-live="polite">
            ${this.messages.length ? this.messages.map(message => this.renderMessage(message)) : html`<p class="empty">The vine is quiet.</p>`}
          </section>
          <grapevine-composer
            .value=${this.draft}
            .valueKey=${`${target?.id ?? 'none'}:${link.cognitoSub}`}
            .agents=${this.bootstrap.agents}
            .disabled=${this.busy || !target}
            .onChange=${(detail: HojaComposerDetail) => { this.draft = detail.value }}
            .onSubmit=${(detail: HojaComposerDetail) => this.submit(detail)}
          ></grapevine-composer>
        `}
      </main>
    `
  }

  private renderMessage(message: ZulipMessage) {
    const when = message.timestamp ? new Date(message.timestamp * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) : ''
    return html`<article><div class="avatar" aria-hidden="true">${(message.sender_full_name ?? '?').slice(0, 1)}</div><div><p class="byline"><strong>${message.sender_full_name ?? `user ${message.sender_id ?? '?'}`}</strong><time>${when}</time></p><p class="matter">${message.content ?? ''}</p></div></article>`
  }

  private renderSignIn() {
    return html`<main class="center"><form @submit=${this.signIn}><p class="eyebrow">Sophia · cloud-2</p><h1>Grapevine</h1><p>Enter with your Sophia identity.</p><label>Email<input type="email" autocomplete="username" .value=${this.identity} @input=${(event: InputEvent) => { this.identity = (event.target as HTMLInputElement).value }} required /></label><label>Password<input type="password" autocomplete="current-password" .value=${this.password} @input=${(event: InputEvent) => { this.password = (event.target as HTMLInputElement).value }} required /></label>${this.error ? html`<p class="error" role="alert">${this.error}</p>` : nothing}<button type="submit" ?disabled=${this.busy}>${this.busy ? 'opening…' : 'open grapevine'}</button></form></main>`
  }

  static styles = css`
    :host { min-height: 100dvh; display: grid; grid-template-rows: auto 1fr; background: var(--mn-color-surface-base, #f5f2e9); color: var(--mn-color-text-primary, #24312a); font-family: var(--mn-font-ui, system-ui); }
    header, main { width: min(54rem, calc(100% - 2rem)); margin-inline: auto; }
    header { display: flex; justify-content: space-between; align-items: end; padding-block: 1.5rem 1rem; border-bottom: 1px solid var(--mn-color-border-subtle, #ccd2cb); }
    header p, h1, h2, p { margin: 0; } header p, .eyebrow { color: var(--mn-color-text-muted); text-transform: uppercase; letter-spacing: .1em; font-size: .72rem; }
    header h1 { font-family: var(--mn-font-prose, Georgia); font-size: clamp(2rem, 6vw, 3.5rem); font-weight: 500; }
    main { min-height: 0; display: grid; grid-template-rows: auto auto 1fr auto; gap: 1rem; padding-block: 1rem max(1rem, env(safe-area-inset-bottom)); }
    nav { display: flex; gap: .5rem; overflow-x: auto; }
    nav button, .quiet { border: 0; border-radius: 999px; background: transparent; color: inherit; padding: .55rem .8rem; font: inherit; cursor: pointer; }
    .preview { color: var(--mn-color-text-muted); font-size: .75rem; letter-spacing: .06em; text-transform: uppercase; }
    nav button.active { background: var(--mn-color-surface-accent-subtle, #dce9df); color: var(--mn-color-text-accent, #2e6a4f); }
    .thread { min-height: 12rem; overflow-y: auto; display: grid; align-content: end; gap: 1rem; padding-block: .5rem; }
    article { display: grid; grid-template-columns: 2.35rem 1fr; gap: .7rem; }
    .avatar { inline-size: 2.35rem; block-size: 2.35rem; display: grid; place-items: center; border-radius: 50%; background: var(--mn-color-surface-accent-subtle, #dce9df); color: var(--mn-color-text-accent, #2e6a4f); }
    .byline { display: flex; gap: .6rem; align-items: baseline; } time { color: var(--mn-color-text-muted); font-size: .78rem; } .matter { white-space: pre-wrap; overflow-wrap: anywhere; margin-block-start: .18rem; font-family: var(--mn-font-prose, Georgia); line-height: 1.5; }
    .empty { color: var(--mn-color-text-muted); text-align: center; padding: 4rem; }
    .link-card { align-self: center; display: grid; grid-template-columns: auto 1fr auto; gap: 1rem; align-items: center; border: 1px solid var(--mn-color-border-subtle); border-radius: 1rem; background: var(--mn-color-surface-raised, white); padding: 1.2rem; }
    .link-card p { color: var(--mn-color-text-muted); margin-block-start: .35rem; line-height: 1.45; } .sigil { font-size: 2rem; color: var(--mn-color-text-accent); }
    button { border: 1px solid var(--mn-color-border-default, #b8c2ba); border-radius: .65rem; background: var(--mn-color-surface-raised, white); padding: .65rem .9rem; font: inherit; cursor: pointer; }
    .error { color: var(--mn-color-text-danger, #9a302a); }
    .center { min-height: 100dvh; place-items: center; align-content: center; }
    form { width: min(24rem, 100%); display: grid; gap: 1rem; padding: 1.5rem; border: 1px solid var(--mn-color-border-subtle); border-radius: 1rem; background: var(--mn-color-surface-raised, white); }
    form label { display: grid; gap: .35rem; font-size: .85rem; } input { box-sizing: border-box; width: 100%; border: 1px solid var(--mn-color-border-default); border-radius: .55rem; background: var(--mn-color-surface-base); color: inherit; padding: .7rem; font: inherit; font-size: 1rem; }
    grapevine-composer { position: sticky; bottom: max(0px, env(safe-area-inset-bottom)); background: var(--mn-color-surface-base); padding-block-start: .25rem; }
    @media (max-width: 38rem) { .link-card { grid-template-columns: auto 1fr; } .link-card button { grid-column: 1 / -1; } }
  `
}

declare global { interface HTMLElementTagNameMap { 'grapevine-app': GrapevineApp } }
