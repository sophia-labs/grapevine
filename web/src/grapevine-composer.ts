import '@shrubbery/hoja'

import type { HojaComposerDetail } from '@shrubbery/hoja'
import { LitElement, css, html } from 'lit'
import { customElement, property } from 'lit/decorators.js'

import type { GrapevineAgent } from './client.js'

export function agentMention(agent: GrapevineAgent): string {
  const label = agent.label.replace(/[|*\n\r]/g, ' ').replace(/\s+/g, ' ').trim()
  if (!label || !Number.isInteger(agent.zulipUserId) || agent.zulipUserId < 1) {
    throw new Error('Agent cannot be represented as a Zulip mention')
  }
  return `@**${label}|${agent.zulipUserId}**`
}

@customElement('grapevine-composer')
export class GrapevineComposer extends LitElement {
  @property({ type: String }) value = ''
  @property({ type: String }) valueKey = ''
  @property({ type: Boolean, reflect: true }) disabled = false
  @property({ attribute: false }) agents: readonly GrapevineAgent[] = []
  @property({ attribute: false }) onChange?: (detail: HojaComposerDetail) => void
  @property({ attribute: false }) onSubmit?: (detail: HojaComposerDetail) => void

  private address(agent: GrapevineAgent): void {
    const separator = this.value && !this.value.endsWith(' ') ? ' ' : ''
    const value = `${this.value}${separator}${agentMention(agent)} `
    this.onChange?.({
      value,
      plainText: value,
      json: { type: 'doc', content: [{ type: 'paragraph', content: [{ type: 'text', text: value }] }] },
      references: [],
      isEmpty: false,
    })
    queueMicrotask(() => this.renderRoot.querySelector<HTMLElement>('hoja-editor')?.focus())
  }

  protected render() {
    return html`
      <div class="address-rail" aria-label="Address a Meaningful Agent">
        <span>address</span>
        ${this.agents.map(agent => html`
          <button type="button" ?disabled=${this.disabled} @click=${() => this.address(agent)}>
            <span aria-hidden="true">✦</span>${agent.label}
          </button>
        `)}
      </div>
      <hoja-editor
        posture="composer"
        label="Message"
        placeholder="Write to the channel or address an Agent…"
        .value=${this.value}
        .valueKey=${this.valueKey}
        .disabled=${this.disabled}
        .onChange=${this.onChange}
        .onSubmit=${this.onSubmit}
      ></hoja-editor>
    `
  }

  static styles = css`
    :host { display: grid; gap: var(--mn-space-2, .5rem); }
    .address-rail { display: flex; align-items: center; gap: .45rem; flex-wrap: wrap; }
    .address-rail > span { color: var(--mn-color-text-muted); font-size: .75rem; letter-spacing: .08em; text-transform: uppercase; }
    button { border: 1px solid var(--mn-color-border-subtle); border-radius: 999px; background: var(--mn-color-surface-raised); color: var(--mn-color-text-primary); padding: .35rem .65rem; font: inherit; cursor: pointer; }
    button:hover:not(:disabled) { border-color: var(--mn-color-border-focus); color: var(--mn-color-text-accent); }
    button span { color: var(--mn-color-text-accent); margin-inline-end: .25rem; }
  `
}

declare global {
  interface HTMLElementTagNameMap {
    'grapevine-composer': GrapevineComposer
  }
}
