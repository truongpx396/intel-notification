// Broadcast: one notification to a list of people or to an audience, reviewed before it goes.

import { field, h, input, plural, replace } from './dom.js';
import { confirm, problem } from './ui.js';

export const title = 'Broadcast';

// A key of this page's own. getRandomValues works on plain HTTP too, where randomUUID does not.
const newKey = () => `console:${Array.from(crypto.getRandomValues(new Uint8Array(12)), (b) => b.toString(16).padStart(2, '0')).join('')}`;

export function show(page, { api, catalog, memory }) {
  const tenantKind = input({ value: memory.tenantKind ?? '', placeholder: 'workspace' });
  const tenantId = input({ value: memory.tenantId ?? '' });

  const recipients = h('textarea', { rows: '4', spellcheck: 'false', placeholder: 'user:42\nuser:43' });
  const audience = input();
  const counted = h('p', { class: 'sub' });
  const people = h('div', {}, field('Recipients', recipients, 'One per line, as kind:id.'), counted);
  const group = h('div', { hidden: true }, field('Audience', audience, 'A group your application defines. The service asks it who is in the group.'));
  const toList = h('input', { type: 'radio', name: 'to', id: 'to-list', checked: true });
  const toAudience = h('input', { type: 'radio', name: 'to', id: 'to-audience' });
  const choose = () => { people.hidden = !toList.checked; group.hidden = toList.checked; };
  toList.addEventListener('change', choose);
  toAudience.addEventListener('change', choose);
  recipients.addEventListener('input', () => {
    const { list, bad } = parse(recipients.value);
    replace(counted, bad ? `Line ${bad} is not kind:id` : list.length ? plural(list.length, 'recipient') : '');
  });

  const topic = h('select', {}, h('option', { value: '' }, 'Choose a topic…'), catalog.topics.map((t) => h('option', { value: t.topic }, t.topic)));
  const goes = h('p', { class: 'sub' });
  const priority = h('select', {}, h('option', { value: '' }, 'The topic’s default'), ['info', 'warning', 'critical'].map((p) => h('option', { value: p }, p)));
  const chosen = () => catalog.topics.find((t) => t.topic === topic.value);
  const channelsOf = (t) => `${t.default_channels.join(', ') || 'no channel'}${t.fallback.length ? `, then ${t.fallback.join(', ')} if that fails` : ''}`;
  topic.addEventListener('change', () => {
    const t = chosen();
    replace(goes, t ? `Goes out on ${channelsOf(t)}. Priority ${t.default_priority}.${t.essential ? ' Essential: recipients cannot turn it off.' : ' Recipients’ preferences apply.'}` : '');
  });

  const heading = input();
  const message = h('textarea', { rows: '3' });
  const data = h('textarea', { rows: '3', spellcheck: 'false', placeholder: '{"label": "Q3 report"}' });
  const key = input({ value: newKey() });
  const alert = h('div', {});
  const receipt = h('div', { 'data-testid': 'receipt', 'aria-live': 'polite' });
  const send = h('button', { type: 'submit', class: 'primary' }, 'Review and send');

  const form = h('form', { class: 'compose', onsubmit: (e) => { e.preventDefault(); review(); } },
    h('fieldset', { class: 'card' }, h('legend', {}, 'Who'),
      h('div', { class: 'pair' }, field('Tenant kind', tenantKind), field('Tenant ID', tenantId)),
      h('div', { class: 'radios' },
        h('div', { class: 'check' }, toList, h('label', { for: 'to-list' }, 'These people')),
        h('div', { class: 'check' }, toAudience, h('label', { for: 'to-audience' }, 'An audience'))),
      people, group),
    h('fieldset', { class: 'card' }, h('legend', {}, 'What'),
      h('div', { class: 'pair' }, field('Topic', topic), field('Priority', priority)),
      goes,
      field('Title', heading, 'Used when the topic has no template for a channel.'),
      field('Message', message),
      field('Data (JSON)', data, 'The values the topic’s templates fill in.')),
    h('fieldset', { class: 'card' }, h('legend', {}, 'Safety'),
      field('Idempotency key', key, 'A broadcast goes out once per key, however often it is sent. Keep it to retry; change it to send something new.')),
    alert, send, receipt);

  replace(page,
    h('header', { class: 'page-head' }, h('div', {},
      h('h1', {}, title),
      h('p', { class: 'lead' }, 'This reaches real people. You see a summary before anything is sent.'))),
    form);

  function parse(text) {
    const list = [];
    const lines = text.split('\n');
    for (let i = 0; i < lines.length; i += 1) {
      const line = lines[i].trim();
      if (!line) continue;
      const at = line.indexOf(':');
      if (at < 1 || at === line.length - 1) return { list, bad: i + 1 };
      list.push({ kind: line.slice(0, at).trim(), id: line.slice(at + 1).trim() });
    }
    return { list };
  }

  // request is the body to send, or the first thing missing from the form.
  function request() {
    const tenant = { kind: tenantKind.value.trim(), id: tenantId.value.trim() };
    if (!tenant.kind || !tenant.id) return { missing: 'Say which tenant this is for: a kind and an id.' };
    const body = { tenant, topic: topic.value, idem_key: key.value.trim() };
    if (toList.checked) {
      const { list, bad } = parse(recipients.value);
      if (bad) return { missing: `Line ${bad} of the recipients is not kind:id, such as user:42.` };
      if (!list.length) return { missing: 'Name at least one recipient.' };
      body.recipients = list;
    } else {
      body.audience = audience.value.trim();
      if (!body.audience) return { missing: 'Name the audience.' };
    }
    if (!body.topic) return { missing: 'Choose a topic.' };
    if (!body.idem_key) return { missing: 'An idempotency key is required: it is what makes a retry safe.' };
    if (priority.value) body.priority = priority.value;
    if (heading.value.trim()) body.title = heading.value.trim();
    if (message.value.trim()) body.body = message.value.trim();
    if (data.value.trim()) {
      try {
        body.data = JSON.parse(data.value);
      } catch {
        return { missing: 'Data is not valid JSON.' };
      }
      if (typeof body.data !== 'object' || body.data === null || Array.isArray(body.data)) return { missing: 'Data must be a JSON object, such as {"label": "x"}.' };
    }
    return { body };
  }

  async function review() {
    replace(alert);
    replace(receipt);
    const { body, missing } = request();
    if (missing) {
      replace(alert, problem(missing));
      return;
    }
    memory.tenantKind = body.tenant.kind;
    memory.tenantId = body.tenant.id;
    const to = body.audience
      ? `everyone in “${body.audience}”`
      : `${plural(body.recipients.length, 'recipient')}: ${body.recipients.slice(0, 5).map((r) => `${r.kind}:${r.id}`).join(', ')}${body.recipients.length > 5 ? ' …' : ''}`;
    const fact = (name, value) => value && [h('dt', {}, name), h('dd', {}, value)];
    const yes = await confirm({
      title: 'Send this broadcast?',
      body: h('dl', {},
        fact('To', to),
        fact('Tenant', `${body.tenant.kind}:${body.tenant.id}`),
        fact('Topic', body.topic),
        fact('Channels', channelsOf(chosen())),
        fact('Priority', body.priority ?? chosen().default_priority),
        fact('Title', body.title),
        fact('Message', body.body)),
      action: 'Send broadcast',
    });
    if (!yes) return;

    send.disabled = true;
    try {
      const answer = await api.post('notifications/broadcast', body);
      if (answer.content_mismatch) {
        replace(receipt, problem('Nothing was sent: this idempotency key was already used for a different broadcast. Change the key to send this one.'));
      } else if (!answer.applied) {
        replace(receipt, h('p', { class: 'receipt neutral' }, 'Already sent: this key was used before, so nothing new went out.'));
      } else {
        replace(receipt, h('p', { class: 'receipt good' },
          'Accepted. It is being delivered; check one recipient under ', h('a', { href: '#/recipient' }, 'Find a recipient'), '. ',
          h('span', { class: 'sub' }, 'Broadcast ', h('code', {}, answer.broadcast_id))));
        key.value = newKey();
      }
    } catch (e) {
      replace(alert, problem(`${e.message} The key is unchanged, so sending again cannot send it twice.`));
    } finally {
      send.disabled = false;
    }
  }
}
