// Failed deliveries: what genuinely failed, why, and replaying it.

import { field, h, identity, input, plural, replace, time } from './dom.js';
import { empty, pill, problem, reasons, replay } from './ui.js';

export const title = 'Failed deliveries';

export function show(page, { api, catalog, memory, setWaiting, recount }) {
  let filters = {};
  let letters = [];
  let counts = [];
  let cursor;
  let asked = 0; // only the latest request draws
  const picked = new Set();

  const tiles = h('section', { class: 'tiles', 'aria-label': 'Waiting for attention, by reason' });
  const alert = h('div', {});
  const selection = h('div', { class: 'selection', hidden: true });
  const results = h('div', {});
  const more = h('button', { type: 'button', class: 'ghost more', hidden: true, onclick: () => load(true) }, 'Load more');

  const tenantKind = input({ value: memory.tenantKind ?? '', placeholder: 'any' });
  const tenantId = input({ value: memory.tenantId ?? '', placeholder: 'any' });
  const channel = h('select', {}, h('option', { value: '' }, 'All channels'), catalog.channels.map((c) => h('option', { value: c }, c)));
  const reason = h('select', {}, h('option', { value: '' }, 'All reasons'), Object.entries(reasons).map(([value, r]) => h('option', { value }, r.title)));
  const replayed = h('input', { type: 'checkbox', id: 'show-replayed' });
  const apply = () => {
    if (Boolean(tenantKind.value.trim()) !== Boolean(tenantId.value.trim())) {
      replace(alert, problem('Give both the tenant kind and its ID, or leave both empty.'));
      return;
    }
    memory.tenantKind = tenantKind.value.trim();
    memory.tenantId = tenantId.value.trim();
    filters = {
      tenant_kind: tenantKind.value.trim(), tenant_id: tenantId.value.trim(), channel: channel.value,
      reason: reason.value, include_replayed: replayed.checked,
    };
    load();
  };
  const form = h('form', { class: 'card filters', onsubmit: (e) => { e.preventDefault(); apply(); } },
    field('Tenant kind', tenantKind),
    field('Tenant ID', tenantId),
    field('Channel', channel),
    field('Reason', reason),
    h('div', { class: 'check' }, replayed, h('label', { for: 'show-replayed' }, 'Show replayed')),
    h('button', { type: 'submit', class: 'primary' }, 'Apply filters'));

  replace(page,
    h('header', { class: 'page-head' },
      h('div', {},
        h('h1', {}, title),
        h('p', { class: 'lead' }, 'Deliveries that genuinely failed. A bounced or unsubscribed address is not a failure: look for it under ',
          h('a', { href: '#/recipient' }, 'Find a recipient'), '.')),
      h('button', { type: 'button', class: 'ghost', onclick: () => load() }, 'Refresh')),
    tiles, form, alert, selection, results, more);

  async function load(next = false) {
    const mine = (asked += 1);
    replace(alert);
    more.hidden = true; // the cursor belongs to what is on screen, which is about to be replaced
    results.setAttribute('aria-busy', 'true');
    try {
      const answer = await api.get('notifications/dead-letters', { ...filters, limit: 50, cursor: next ? cursor : undefined });
      if (mine !== asked) return;
      letters = next ? [...letters, ...answer.items] : answer.items;
      cursor = answer.next_cursor;
      if (answer.counts) {
        counts = answer.counts;
        if (!filters.tenant_id) setWaiting(total(counts));
      }
      if (!next) picked.clear();
      draw();
    } catch (e) {
      if (mine !== asked) return;
      if (!next) {
        letters = [];
        cursor = undefined;
        replace(results);
        replace(tiles);
      }
      more.hidden = true;
      replace(alert, problem(e.message));
    } finally {
      results.removeAttribute('aria-busy');
    }
  }

  const total = (list) => list.reduce((n, c) => n + c.count, 0);

  function draw() {
    drawTiles();
    drawSelection();
    more.hidden = !cursor;
    if (letters.length === 0) {
      const filtered = Object.values(filters).some(Boolean);
      replace(results, filtered
        ? empty('Nothing matches these filters', 'Widen them, or turn on “Show replayed”.')
        : empty('Nothing needs attention', 'Deliveries that genuinely fail appear here.'));
      return;
    }
    const all = h('input', {
      type: 'checkbox', 'aria-label': 'Select all listed',
      checked: letters.filter((d) => d.replayable).every((d) => picked.has(d.id)) && picked.size > 0,
      onchange: (e) => {
        picked.clear();
        if (e.target.checked) for (const d of letters) if (d.replayable) picked.add(d.id);
        draw();
      },
    });
    const columns = ['Failed', 'Recipient', 'Notification', 'Channel', 'Reason', 'Error', 'Tries', ''];
    replace(results, h('div', { class: 'card table-wrap' },
      h('table', {},
        h('thead', {}, h('tr', {}, h('th', {}, all), columns.map((c) => h('th', { scope: 'col' }, c)))),
        h('tbody', {}, letters.map(row)))));
  }

  function drawTiles() {
    replace(tiles, Object.entries(reasons).map(([key, r]) => {
      const mine = counts.filter((c) => c.reason === key);
      const n = total(mine);
      return h('button', {
        type: 'button', class: `tile ${n ? r.tone : 'quiet'}`, 'aria-pressed': String(filters.reason === key),
        onclick: () => { reason.value = filters.reason === key ? '' : key; apply(); },
      },
        h('span', { class: 'tile-title' }, r.title),
        h('span', { class: 'tile-count' }, String(n)),
        h('span', { class: 'tile-split' }, mine.length ? mine.map((c) => `${c.channel || 'no channel'} ${c.count}`).join(' · ') : 'none waiting'),
        h('span', { class: 'tile-advice' }, r.advice));
    }));
  }

  function drawSelection() {
    selection.hidden = picked.size === 0;
    replace(selection,
      h('strong', {}, `${plural(picked.size, 'delivery', 'deliveries')} selected`),
      h('button', { type: 'button', class: 'primary', onclick: () => again(letters.filter((d) => picked.has(d.id))) }, 'Replay selected'),
      h('button', { type: 'button', class: 'ghost', onclick: () => { picked.clear(); draw(); } }, 'Clear selection'));
  }

  async function again(chosen) {
    if (!await replay(api, chosen)) return;
    recount();
    load();
  }

  function row(d) {
    const pick = d.replayable && h('input', {
      type: 'checkbox', checked: picked.has(d.id), 'aria-label': `Select delivery to ${identity(d.recipient)}`,
      onchange: (e) => { if (e.target.checked) picked.add(d.id); else picked.delete(d.id); draw(); },
    });
    return h('tr', {
      dataset: { id: d.id }, class: d.replayed_at ? 'done' : undefined,
      onclick: (e) => { if (!e.target.closest('button, input, a')) details(d); },
    },
      h('td', {}, pick),
      h('td', { class: 'nowrap' }, time(d.created_at)),
      h('td', {}, h('div', {}, identity(d.recipient)), h('div', { class: 'sub' }, identity(d.tenant))),
      h('td', {}, h('button', { type: 'button', class: 'link', onclick: () => details(d) }, d.topic || '(no topic)'),
        h('div', { class: 'sub' }, d.priority)),
      h('td', {}, d.channel || '—'),
      h('td', {}, pill(reasons[d.reason] ?? { label: d.reason, tone: 'neutral' })),
      h('td', {}, h('div', { class: 'clip', title: d.last_error }, d.last_error)),
      h('td', { class: 'num' }, String(d.attempts)),
      h('td', { class: 'nowrap act' }, action(d)));
  }

  function action(d) {
    if (d.replayed_at) return h('span', { class: 'sub' }, 'Replayed ', time(d.replayed_at));
    if (!d.replayable) return h('span', { class: 'sub', title: 'The dead letter holds no delivery to replay.' }, 'Producer must resend');
    return h('button', { type: 'button', onclick: () => again([d]) }, 'Replay');
  }

  // details is everything known about one failure, beside the list.
  function details(d) {
    const r = reasons[d.reason];
    const who = d.recipient && d.tenant && new URLSearchParams({
      tenant_kind: d.tenant.kind, tenant_id: d.tenant.id, recipient_kind: d.recipient.kind, recipient_id: d.recipient.id,
    });
    const passed = d.deliver_before && new Date(d.deliver_before) <= new Date();
    const fact = (name, value) => value !== undefined && value !== '' && [h('dt', {}, name), h('dd', {}, value)];
    const drawer = h('dialog', { class: 'drawer', 'aria-labelledby': 'drawer-title' },
      h('header', {},
        h('h2', { id: 'drawer-title' }, `${d.topic || 'No topic'} · ${d.channel || 'no channel'}`),
        h('button', { type: 'button', class: 'ghost', onclick: () => drawer.close() }, 'Close')),
      pill(r ?? { label: d.reason, tone: 'neutral' }),
      r && h('p', {}, r.advice),
      passed && !d.replayed_at && h('p', { class: 'note' }, 'Its deadline has passed: replaying it sends nothing and records it as expired.'),
      h('h3', {}, 'What went wrong'),
      h('pre', {}, d.last_error),
      h('dl', {},
        fact('Recipient', identity(d.recipient)),
        fact('Tenant', identity(d.tenant)),
        fact('Priority', d.priority),
        fact('Attempts', String(d.attempts)),
        fact('Failed', new Date(d.created_at).toLocaleString()),
        fact('Deadline', d.deliver_before && new Date(d.deliver_before).toLocaleString()),
        fact('Replayed', d.replayed_at && new Date(d.replayed_at).toLocaleString()),
        fact('Notification', d.notification_id),
        fact('Dead letter', d.id)),
      h('div', { class: 'actions' },
        who && h('a', { class: 'button', href: `#/recipient?${who}` }, 'Find this recipient'),
        d.replayable && !d.replayed_at && h('button', { type: 'button', class: 'primary', onclick: () => { drawer.close(); again([d]); } }, 'Replay')));
    drawer.addEventListener('close', () => drawer.remove());
    document.body.append(drawer);
    drawer.showModal();
  }

  apply();
}
