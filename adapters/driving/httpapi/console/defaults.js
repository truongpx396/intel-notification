// Tenant defaults: what applies to everyone in a tenant who has not chosen, and what they cannot change.

import { field, h, input, plural, replace } from './dom.js';
import { confirm, empty, problem, toast } from './ui.js';

export const title = 'Tenant defaults';

export function show(page, { api, catalog, memory }) {
  const tenantKind = input({ value: memory.tenantKind ?? '', required: true, placeholder: 'workspace' });
  const tenantId = input({ value: memory.tenantId ?? '', required: true });
  const alert = h('div', {});
  const results = h('div', {});
  const bar = h('div', { class: 'savebar', hidden: true });
  let tenant; // the tenant shown
  let stored = new Map(); // what is saved for it
  const changes = new Map(); // what would be saved
  let asked = 0;

  const form = h('form', {
    class: 'card filters',
    onsubmit: async (e) => {
      e.preventDefault();
      const wanted = { kind: tenantKind.value.trim(), id: tenantId.value.trim() };
      memory.tenantKind = wanted.kind;
      memory.tenantId = wanted.id;
      if (changes.size && !await confirm({
        title: 'Discard unsaved changes?',
        body: h('p', {}, `${plural(changes.size, 'change')} for ${tenant.kind}:${tenant.id} will be lost.`),
        action: 'Discard',
      })) return;
      load(wanted);
    },
  },
    field('Tenant kind', tenantKind),
    field('Tenant ID', tenantId),
    h('button', { type: 'submit', class: 'primary' }, 'Load'));

  replace(page,
    h('header', { class: 'page-head' }, h('div', {},
      h('h1', {}, title),
      h('p', { class: 'lead' }, 'What applies to everyone in a tenant who has not chosen for themselves. A locked choice overrides theirs.'))),
    form, alert, results, bar);

  const path = (of) => `tenants/${encodeURIComponent(of.kind)}/${encodeURIComponent(of.id)}/preferences`;
  const keyOf = (topic, channel) => JSON.stringify([topic, channel]);

  // The matrix and its Save are taken away while another loads, so Save cannot write one tenant's edits to another.
  async function load(wanted) {
    const mine = (asked += 1);
    replace(alert);
    replace(results, h('p', { class: 'sub' }, 'Loading…'));
    changes.clear();
    bar.hidden = true;
    try {
      const answer = await api.get(path(wanted));
      if (mine !== asked) return;
      tenant = wanted;
      stored = new Map(answer.preferences.map((p) => [keyOf(p.topic, p.channel), p]));
      draw();
    } catch (e) {
      if (mine !== asked) return;
      replace(results);
      replace(alert, problem(e.message));
    }
  }

  function draw() {
    if (catalog.topics.length === 0) {
      replace(results, empty('No topics yet', 'Defaults are set per topic. Register one through the Catalog first.'));
      return;
    }
    const channels = [...new Set([...catalog.channels, ...[...stored.values()].map((p) => p.channel)])].sort();
    replace(results,
      h('h2', { class: 'matrix-title' }, `Defaults for ${tenant.kind}:${tenant.id}`),
      h('div', { class: 'card table-wrap' },
        h('table', { class: 'matrix' },
          h('thead', {}, h('tr', {}, h('th', { scope: 'col' }, 'Topic'), channels.map((c) => h('th', { scope: 'col' }, c)))),
          h('tbody', {}, catalog.topics.map((t) => h('tr', {},
            h('th', { scope: 'row' }, t.topic, t.essential && h('div', { class: 'sub' }, 'essential')),
            channels.map((c) => h('td', {}, cell(t, c)))))))),
      h('p', { class: 'hint' }, 'Once saved, a choice can be changed or unlocked but not returned to “Default”.'));
    drawBar();
  }

  // cell is one topic on one channel: the topic's default, or the tenant's own choice, and its lock.
  function cell(topic, channel) {
    const named = topic.default_channels.includes(channel) || topic.fallback.includes(channel);
    if (topic.essential && named) {
      return h('span', { class: 'sub', title: 'An essential topic’s own channels cannot be turned off.' }, 'Always on');
    }
    const key = keyOf(topic.topic, channel);
    const saved = stored.get(key);
    const now = changes.get(key) ?? saved;
    const select = h('select', {
      'aria-label': `${topic.topic} on ${channel}`,
      value: now ? (now.enabled ? 'on' : 'off') : 'default',
      onchange: () => {
        if (select.value === 'default') set(key, undefined);
        else set(key, { topic: topic.topic, channel, enabled: select.value === 'on', locked: now?.locked ?? false });
      },
    },
      !saved && h('option', { value: 'default' }, `Default (${named ? 'on' : 'off'}${topic.fallback.includes(channel) ? ', fallback' : ''})`),
      h('option', { value: 'on' }, 'On'),
      h('option', { value: 'off' }, 'Off'));
    const locked = now?.locked ?? false;
    const lock = h('button', {
      type: 'button', class: 'lock', 'aria-pressed': String(locked), 'aria-label': `Lock ${topic.topic} on ${channel}`,
      title: locked ? 'Locked: recipients cannot change it' : 'Lock it, so recipients cannot change it',
      // Locking a default fixes it at what it is now.
      onclick: () => set(key, { topic: topic.topic, channel, enabled: now ? now.enabled : named, locked: !locked }),
    }, locked ? 'Locked' : 'Lock');
    return h('div', { class: changes.has(key) ? 'cell changed' : 'cell' }, select, lock);
  }

  function set(key, choice) {
    const saved = stored.get(key);
    if (!choice || (saved && saved.enabled === choice.enabled && saved.locked === choice.locked)) changes.delete(key);
    else changes.set(key, choice);
    const focused = document.activeElement?.getAttribute('aria-label');
    draw();
    // Drawing again replaced the control being used: give it the focus back.
    if (focused) results.querySelector(`[aria-label="${CSS.escape(focused)}"]`)?.focus();
  }

  function drawBar() {
    bar.hidden = changes.size === 0;
    replace(bar,
      h('strong', {}, plural(changes.size, 'unsaved change')),
      h('button', { type: 'button', class: 'primary', onclick: save }, 'Save changes'),
      h('button', { type: 'button', class: 'ghost', onclick: () => { changes.clear(); replace(alert); draw(); } }, 'Discard'));
  }

  async function save() {
    replace(alert);
    const rows = [...changes.values()];
    try {
      const of = tenant;
      await api.put(path(of), rows);
      toast(`Saved ${plural(rows.length, 'change')} for ${of.kind}:${of.id}.`);
      await load(of);
    } catch (e) {
      // Nothing was written: the service checks every row before any. Say which one it refused.
      const refused = e.row === undefined ? '' : `${rows[e.row].topic} on ${rows[e.row].channel}: `;
      replace(alert, problem(`Nothing was saved. ${refused}${e.message}`));
    }
  }
}
