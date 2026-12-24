// Elements are built here, and whatever they show is only ever set as text: a title a producer wrote or an
// error a provider returned is never read as markup.

export function h(tag, props = {}, ...children) {
  const el = document.createElement(tag);
  let value;
  for (const [name, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (name.startsWith('on')) el.addEventListener(name.slice(2), v);
    else if (name === 'class') el.className = v;
    else if (name === 'value') value = v;
    else if (name === 'checked' || name === 'disabled') el[name] = v;
    else if (name === 'dataset') Object.assign(el.dataset, v);
    else el.setAttribute(name, v === true ? '' : String(v));
  }
  append(el, children);
  if (value !== undefined) el.value = value; // after the children: a select needs its options first
  return el;
}

export function append(el, ...children) {
  for (const child of children.flat(Infinity)) {
    if (child === undefined || child === null || child === false) continue;
    el.append(child instanceof Node ? child : String(child));
  }
  return el;
}

export function replace(el, ...children) {
  el.replaceChildren();
  return append(el, ...children);
}

let fields = 0;

// field labels a control, and ties its hint to it for a screen reader.
export function field(label, control, hint) {
  if (!control.id) control.id = `field-${(fields += 1)}`;
  const note = hint ? h('p', { class: 'hint', id: `${control.id}-hint` }, hint) : null;
  if (note) control.setAttribute('aria-describedby', note.id);
  return h('div', { class: 'field' }, h('label', { for: control.id }, label), control, note);
}

export function input(props = {}) {
  return h('input', { type: 'text', autocomplete: 'off', spellcheck: 'false', ...props });
}

export const identity = (x) => (x ? `${x.kind}:${x.id}` : '—');

export const plural = (n, one, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

// ago says an instant the way a person would, and time() keeps the exact one on hover.
export function ago(iso, now = Date.now()) {
  const seconds = Math.round((now - new Date(iso).getTime()) / 1000);
  const [n, unit] =
    Math.abs(seconds) < 60 ? [0, ''] :
    Math.abs(seconds) < 3600 ? [Math.round(seconds / 60), 'min'] :
    Math.abs(seconds) < 86400 ? [Math.round(seconds / 3600), 'h'] : [Math.round(seconds / 86400), 'd'];
  if (!unit) return 'just now';
  if (Math.abs(n) > 30 && unit === 'd') return new Date(iso).toLocaleDateString();
  return n < 0 ? `in ${-n} ${unit}` : `${n} ${unit} ago`;
}

export function time(iso) {
  return h('time', { datetime: iso, title: new Date(iso).toLocaleString() }, ago(iso));
}
