// Find a recipient: what one person was sent, and where each delivery stands.

import { field, h, input, plural, replace, time } from './dom.js';
import { empty, pill, problem, replay, states } from './ui.js';

export const title = 'Find a recipient';

export function show(page, { api, catalog, memory, params, recount }) {
  const value = (name, fallback = '') => params.get(name) ?? fallback;
  const tenantKind = input({ value: value('tenant_kind', memory.tenantKind), required: true, placeholder: 'workspace' });
  const tenantId = input({ value: value('tenant_id', memory.tenantId), required: true });
  const kind = input({ value: value('recipient_kind', memory.recipientKind), required: true, placeholder: 'user' });
  const id = input({ value: value('recipient_id'), required: true });
  const key = input({ value: value('idem_key') });
  const topic = h('select', {}, h('option', { value: '' }, 'All topics'), catalog.topics.map((t) => h('option', { value: t.topic }, t.topic)));
  topic.value = value('topic');

  const results = h('div', { class: 'results', 'aria-live': 'polite' });
  let query;
  let shown; // the query of what is on screen
  let found = [];
  let cursor;
  let asked = 0;

  const form = h('form', {
    class: 'card lookup',
    onsubmit: (e) => {
      e.preventDefault();
      memory.tenantKind = tenantKind.value.trim();
      memory.tenantId = tenantId.value.trim();
      memory.recipientKind = kind.value.trim();
      query = {
        tenant_kind: tenantKind.value.trim(), tenant_id: tenantId.value.trim(), recipient_kind: kind.value.trim(),
        recipient_id: id.value.trim(), idem_key: key.value.trim(), topic: topic.value,
      };
      // The address says what is shown, so it can be sent to a colleague. It holds ids, never the token.
      history.replaceState(null, '', `#/recipient?${new URLSearchParams(Object.entries(query).filter(([, v]) => v))}`);
      replace(results, h('p', { class: 'sub' }, 'Looking…'));
      load();
    },
  },
    field('Tenant kind', tenantKind),
    field('Tenant ID', tenantId),
    field('Recipient kind', kind),
    field('Recipient ID', id),
    field('Notification key (optional)', key),
    field('Topic', topic),
    h('button', { type: 'submit', class: 'primary' }, 'Look up'));

  replace(page,
    h('header', { class: 'page-head' }, h('div', {},
      h('h1', {}, title),
      h('p', { class: 'lead' }, 'Did they get it? Ids are matched exactly, inside the tenant you name.'))),
    form, results);

  async function load(next = false) {
    const mine = (asked += 1);
    const wanted = next ? shown : query;
    try {
      const answer = await api.get('recipients/notifications', { ...wanted, limit: 20, cursor: next ? cursor : undefined });
      if (mine !== asked) return;
      shown = wanted;
      found = next ? [...found, ...answer.items] : answer.items;
      cursor = answer.next_cursor;
      draw();
    } catch (e) {
      if (mine === asked) replace(results, problem(e.message));
    }
  }

  function draw() {
    if (found.length === 0) {
      replace(results, empty('Nothing found',
        'Nothing that matches was sent to this recipient in this tenant. Check the ids: they are matched exactly.'));
      return;
    }
    replace(results,
      h('p', { class: 'sub' }, `${plural(found.length, 'notification')}, newest first${cursor ? ', and more' : ''}`),
      found.map(card),
      cursor && h('button', { type: 'button', class: 'ghost more', onclick: () => load(true) }, 'Load more'));
  }

  function inbox(n) {
    if (n.canceled_at) return ['Canceled by the producer ', time(n.canceled_at)];
    if (!n.inbox_visible) return 'Not shown in their inbox';
    if (new Date(n.visible_from) > new Date()) return ['Appears in their inbox ', time(n.visible_from)];
    if (n.archived_at) return ['In their inbox · archived ', time(n.archived_at)];
    if (n.read_at) return ['In their inbox · read ', time(n.read_at)];
    if (n.seen_at) return ['In their inbox · seen ', time(n.seen_at), ', not opened'];
    return 'In their inbox · not seen yet';
  }

  function delivery(d) {
    const state = states[d.state] ?? { label: d.state, tone: 'neutral' };
    const letter = d.dead_letter_id && { id: d.dead_letter_id, channel: d.channel, recipient: { kind: shown.recipient_kind, id: shown.recipient_id }, reason: d.state };
    return h('li', { 'data-channel': d.channel },
      h('span', { class: 'channel' }, d.channel),
      pill(d.state === 'pending' && d.attempts > 0 ? { label: 'Retrying', tone: 'warning', hint: 'An attempt failed: it will be tried again.' } : state),
      h('span', { class: 'detail' }, [d.provider_status, d.detail].filter(Boolean).join(' · ')),
      h('span', { class: 'sub nowrap' }, d.attempts > 1 && `${d.attempts} tries · `, d.state === 'pending' ? 'due ' : '', time(d.at)),
      letter && h('button', { type: 'button', onclick: () => again(letter) }, 'Replay'));
  }

  async function again(letter) {
    if (!await replay(api, [letter])) return;
    recount();
    load();
  }

  function card(n) {
    return h('article', { class: 'card sent' },
      h('header', {},
        h('h2', {}, n.title || n.topic),
        n.title && h('span', { class: 'chip' }, n.topic),
        n.priority !== 'info' && h('span', { class: `chip ${n.priority}` }, n.priority),
        h('span', { class: 'sub nowrap' }, time(n.created_at))),
      h('p', { class: 'inbox' }, inbox(n)),
      n.deliveries.length
        ? h('ul', { class: 'deliveries' }, n.deliveries.map(delivery))
        : h('p', { class: 'sub' }, 'No delivery was made: every channel was off for them, or none applies.'),
      h('p', { class: 'sub meta' }, 'Key ', h('code', {}, n.idem_key), ' · ID ', h('code', {}, n.id)));
  }

  if (value('recipient_id')) form.requestSubmit();
}
