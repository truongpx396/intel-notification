// The notification console: sign in with an operator token, then four pages over the operator routes.

import { client } from './api.js';
import * as broadcast from './broadcast.js';
import * as defaults from './defaults.js';
import { field, h, input, replace } from './dom.js';
import * as failed from './failed.js';
import * as recipient from './recipient.js';
import { problem } from './ui.js';

// The token is kept for this tab only: it goes when the tab closes or the user signs out, and no other tab has it.
const TOKEN = 'notify.operatorToken';
const pages = { failed, recipient, broadcast, defaults };
const root = document.getElementById('root');

let session; // { api, catalog, main, memory, badge } while signed in

function showSignIn(message) {
  session = undefined;
  document.title = 'Sign in · Notification console';
  const token = input({ type: 'password', required: true });
  const alert = h('div', {}, message && problem(message));
  const button = h('button', { type: 'submit', class: 'primary' }, 'Sign in');
  const form = h('form', {
    class: 'card signin',
    onsubmit: async (event) => {
      event.preventDefault();
      button.disabled = true;
      replace(alert);
      const failure = await open(token.value.trim());
      button.disabled = false;
      if (failure) {
        replace(alert, problem(failure.message));
        token.select();
      }
    },
  },
    h('h1', {}, 'Notification console'),
    h('p', { class: 'lead' }, 'Sign in with an operator token. It administers one realm.'),
    field('Operator token', token),
    alert,
    button,
    h('p', { class: 'hint' }, 'The token is kept in this tab only, and forgotten when you sign out or close it.'));
  replace(root, form);
  token.focus();
}

function signOut(message) {
  sessionStorage.removeItem(TOKEN);
  for (const dialog of document.querySelectorAll('dialog')) dialog.remove();
  history.replaceState(null, '', location.pathname);
  showSignIn(message);
}

// open signs in with token, and returns why it could not.
async function open(token) {
  let signedIn = false;
  const api = client(token, () => {
    if (!signedIn) return;
    signedIn = false; // several calls in flight are refused together: sign out once
    signOut('Your token is no longer accepted. Sign in again.');
  });
  let catalog;
  try {
    catalog = await api.get('catalog');
  } catch (e) {
    return e;
  }
  signedIn = true;
  sessionStorage.setItem(TOKEN, token);
  shell(api, catalog);
  return undefined;
}

function shell(api, catalog) {
  const badge = h('span', { class: 'badge', hidden: true });
  const link = (name, ...content) => h('a', { href: `#/${name}`, dataset: { page: name } }, ...content);
  const main = h('main', { id: 'main', tabindex: '-1' });
  session = { api, catalog, main, badge, memory: {} };

  replace(root, h('div', { class: 'shell' },
    h('aside', { class: 'sidebar' },
      h('p', { class: 'brand' }, h('span', { class: 'logo', 'aria-hidden': 'true' }, '✉'), 'Notification console'),
      h('p', { class: 'realm' }, 'Realm ', h('strong', { 'data-testid': 'realm' }, catalog.realm)),
      h('nav', { 'aria-label': 'Pages' },
        link('failed', 'Failed deliveries', badge),
        link('recipient', 'Find a recipient'),
        link('broadcast', 'Broadcast'),
        link('defaults', 'Tenant defaults')),
      h('button', { type: 'button', class: 'ghost signout', onclick: () => signOut() }, 'Sign out')),
    main));

  recount();
  route();
}

// The sidebar says how much is waiting, whichever page is open.
function recount() {
  session?.api.get('notifications/dead-letters', { limit: 1 })
    .then((page) => setWaiting(page.counts.reduce((n, c) => n + c.count, 0)))
    .catch(() => {});
}

function setWaiting(n) {
  if (!session) return;
  session.badge.hidden = n === 0;
  replace(session.badge, ' ', String(n));
}

function route() {
  if (!session) return;
  const [path, query] = location.hash.replace(/^#\/?/, '').split('?');
  const name = Object.hasOwn(pages, path) ? path : 'failed';
  for (const a of root.querySelectorAll('nav a')) {
    if (a.dataset.page === name) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  for (const dialog of document.querySelectorAll('dialog')) dialog.close();
  document.title = `${pages[name].title} · Notification console`;
  // A page draws into its own element: an answer that arrives after it was left changes nothing on screen.
  const page = h('div', { class: 'page' });
  replace(session.main, page);
  pages[name].show(page, { ...session, setWaiting, recount, params: new URLSearchParams(query) });
}

addEventListener('hashchange', route);

// A reload signs in again with the tab's token. Only a refusal forgets it: a service that is restarting does not.
async function resume(token) {
  const failure = await open(token);
  if (!failure) return;
  if (failure.status === 401) {
    signOut(failure.message);
    return;
  }
  replace(root, h('div', { class: 'card signin' },
    problem(failure.message),
    h('button', { type: 'button', class: 'primary', onclick: () => resume(token) }, 'Try again'),
    h('button', { type: 'button', class: 'ghost', onclick: () => signOut() }, 'Sign out')));
}

const kept = sessionStorage.getItem(TOKEN);
if (kept) resume(kept);
else showSignIn();
