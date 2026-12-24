// What the pages share: messages, dialogs, the words for a delivery's state, and replaying.

import { h, identity, plural } from './dom.js';

// Why a delivery is in the dead letters, and what to do about it (docs/operations.md § Dead letters).
export const reasons = {
  max_attempts: {
    label: 'Gave up', tone: 'serious', title: 'Gave up after retries',
    advice: 'The provider kept failing. Check that it is up, then replay.',
  },
  rejected: {
    label: 'Refused', tone: 'critical', title: 'Refused',
    advice: 'Replayed as it is, it gets the same answer. First fix what refused it: the template, the address or the provider’s settings.',
  },
  poison: {
    label: 'Crashed a worker', tone: 'warning', title: 'Could not be processed',
    advice: 'It broke the worker that took it, each time. Read the error before replaying.',
  },
};

// Where a delivery stands. "Delivered" is the provider taking it, not the person reading it.
export const states = {
  delivered: { label: 'Delivered', tone: 'good', hint: 'The provider accepted it. That is not proof it was read.' },
  pending: { label: 'Queued', tone: 'neutral', hint: 'Waiting to be sent, or to be tried again.' },
  waiting_digest: { label: 'Waiting for digest', tone: 'neutral', hint: 'Held to be sent with others in one message.' },
  rejected: { label: 'Refused', tone: 'critical', hint: 'The provider or the engine refused it.' },
  max_attempts: { label: 'Gave up', tone: 'serious', hint: 'Every attempt failed.' },
  suppressed: { label: 'Suppressed', tone: 'warning', hint: 'This address bounced, complained or unsubscribed: nothing is sent to it.' },
  no_address: { label: 'No address', tone: 'warning', hint: 'The recipient has no address for this channel.' },
  expired: { label: 'Expired', tone: 'warning', hint: 'Its deadline passed before it could be sent.' },
  canceled: { label: 'Canceled', tone: 'neutral', hint: 'The producer canceled it.' },
  dropped_quota: { label: 'Dropped: over quota', tone: 'warning', hint: 'The channel’s quota was used up.' },
};

const glyphs = { good: '✓', warning: '!', serious: '!', critical: '✕', neutral: '•' };

// pill is a state as a word and a sign, never as a colour alone.
export function pill({ label, tone, hint }) {
  return h('span', { class: `pill ${tone}`, title: hint }, h('span', { class: 'glyph', 'aria-hidden': 'true' }, glyphs[tone]), label);
}

export function toast(message, tone = 'good') {
  const note = h('p', { class: `toast ${tone}` }, message);
  document.getElementById('toasts').append(note);
  setTimeout(() => note.remove(), tone === 'good' ? 6000 : 12000);
}

export function problem(message) {
  return h('p', { class: 'problem', role: 'alert' }, message);
}

export function empty(title, explanation) {
  return h('div', { class: 'empty' }, h('p', { class: 'empty-title' }, title), h('p', {}, explanation));
}

let dialogs = 0;

// confirm asks before something that reaches people, and resolves to whether to go on.
export function confirm({ title, body, action }) {
  return new Promise((resolve) => {
    const id = `dialog-${(dialogs += 1)}`;
    let yes = false;
    const dialog = h('dialog', { class: 'modal', 'aria-labelledby': id },
      h('h2', { id }, title),
      body,
      h('div', { class: 'actions' },
        h('button', { type: 'button', class: 'ghost', onclick: () => dialog.close() }, 'Cancel'),
        h('button', { type: 'button', class: 'primary', onclick: () => { yes = true; dialog.close(); } }, action)));
    dialog.addEventListener('close', () => { dialog.remove(); resolve(yes); });
    document.body.append(dialog);
    dialog.showModal();
  });
}

// replay asks, then re-drives each dead letter. Each is replayed once however often it is asked (D43).
// Resolves to whether anything was asked of the service.
export async function replay(api, letters) {
  const [first] = letters;
  const one = letters.length === 1;
  const passed = letters.filter((d) => d.deliver_before && new Date(d.deliver_before) <= new Date()).length;
  const refused = letters.some((d) => d.reason === 'rejected');
  const where = first.recipient ? ` to ${identity(first.recipient)} by ${first.channel}` : ` on ${first.channel}`;
  const yes = await confirm({
    title: one ? 'Replay this delivery?' : `Replay ${letters.length} deliveries?`,
    body: [
      h('p', {}, one ? `It is queued again and sent${where}.` : 'Each one is queued again and sent.'),
      refused && h('p', { class: 'note' }, 'Refused deliveries are refused again unless what refused them has been fixed.'),
      passed > 0 && h('p', { class: 'note' }, `The deadline has passed for ${passed === letters.length ? (one ? 'it' : 'all of them') : passed}: ${passed === 1 ? 'it' : 'they'} will be recorded as expired and not sent.`),
    ],
    action: 'Replay',
  });
  if (!yes) return false;

  let queued = 0;
  const failures = [];
  for (const letter of letters) {
    try {
      await api.post(`notifications/dead-letters/${encodeURIComponent(letter.id)}/replay`);
      queued += 1;
    } catch (e) {
      if (e.status === 401) return true;
      failures.push(e.message);
    }
  }
  if (queued) toast(`${plural(queued, 'delivery', 'deliveries')} queued again.`);
  if (failures.length) toast(`${plural(failures.length, 'delivery', 'deliveries')} could not be replayed: ${failures[0]}`, 'critical');
  return true;
}
