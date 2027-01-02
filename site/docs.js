// Search, copy buttons and the "On this page" highlight. Reading needs none.
(function () {
  'use strict';
  const $ = (id) => document.getElementById(id);
  const root = document.body.dataset.root;

  // ---- copy ----
  for (const button of document.querySelectorAll('.copy')) {
    button.hidden = false;
    button.addEventListener('click', async () => {
      const code = button.parentElement.querySelector('code');
      let done = true;
      try {
        await navigator.clipboard.writeText(code.textContent);
      } catch {
        done = false;
        getSelection().selectAllChildren(code);
      }
      button.textContent = done ? 'Copied' : 'Selected';
      $('copy-status').textContent = done ? 'Copied to the clipboard.' : 'Copying failed. The text is selected.';
      setTimeout(() => { button.textContent = 'Copy'; }, 2000);
    });
  }

  // ---- the section being read ----
  const links = [...document.querySelectorAll('.toc a')];
  const targets = links.map((a) => $(a.hash.slice(1)));
  function spy() {
    let now = 0;
    targets.forEach((t, i) => { if (t.getBoundingClientRect().top < 120) now = i; });
    // At the very bottom the last sections can never reach the top.
    if (innerHeight + scrollY >= document.documentElement.scrollHeight - 4) now = links.length - 1;
    links.forEach((a, i) => (i === now ? a.setAttribute('aria-current', 'location') : a.removeAttribute('aria-current')));
  }
  if (links.length) {
    addEventListener('scroll', spy, { passive: true });
    spy();
  }
  // A menu choice closes the menu.
  for (const a of document.querySelectorAll('.menus a')) a.addEventListener('click', () => { a.closest('details').open = false; });

  // ---- search ----
  const dialog = $('search');
  const input = $('q');
  const list = $('results');
  let index = null;
  let on = 0;

  async function open() {
    if (dialog.open) return;
    dialog.showModal();
    input.select();
    if (!index) {
      try {
        const res = await fetch(`${root}docs/search-index.json`);
        if (!res.ok) throw new Error(res.status);
        index = await res.json();
      } catch {
        $('count').textContent = 'The search index could not be loaded.';
        return;
      }
    }
    find();
  }

  /** Marks the words in text, without building HTML from it. */
  function marked(node, text, words) {
    const re = new RegExp(`(${words.map((w) => w.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|')})`, 'gi');
    text.split(re).forEach((part, i) => {
      if (i % 2) {
        const m = document.createElement('mark');
        m.textContent = part;
        node.append(m);
      } else node.append(part);
    });
    return node;
  }

  function find() {
    list.replaceChildren();
    on = 0;
    const words = input.value.toLowerCase().split(/\s+/).filter(Boolean);
    if (!index || !words.length) {
      $('count').textContent = '';
      return;
    }
    const hits = [];
    for (const e of index) {
      const head = `${e.p} ${e.h}`.toLowerCase();
      const body = e.t.toLowerCase();
      if (!words.every((w) => head.includes(w) || body.includes(w))) continue;
      hits.push({ e, score: words.filter((w) => head.includes(w)).length });
    }
    hits.sort((a, b) => b.score - a.score);
    $('count').textContent = hits.length ? `${hits.length} result${hits.length > 1 ? 's' : ''}` : 'No results';
    for (const { e } of hits.slice(0, 20)) {
      const a = document.createElement('a');
      a.href = root + e.u;
      const title = document.createElement('strong');
      const at = Math.max(0, e.t.toLowerCase().indexOf(words[0]) - 40);
      const snippet = document.createElement('span');
      a.append(
        marked(title, e.h === e.p ? e.p : `${e.p} › ${e.h}`, words),
        marked(snippet, `${at ? '…' : ''}${e.t.slice(at, at + 140)}`, words),
      );
      a.addEventListener('click', () => dialog.close());
      const li = document.createElement('li');
      li.append(a);
      list.append(li);
    }
    select(0);
  }

  function select(i) {
    const all = list.querySelectorAll('a');
    if (!all.length) return;
    on = (i + all.length) % all.length;
    all.forEach((a, k) => a.classList.toggle('on', k === on));
    all[on].scrollIntoView({ block: 'nearest' });
  }

  $('search-open').hidden = false;
  $('search-open').addEventListener('click', open);
  input.addEventListener('input', find);
  input.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      select(on + (e.key === 'ArrowDown' ? 1 : -1));
    } else if (e.key === 'Enter') {
      e.preventDefault();
      list.querySelector('a.on')?.click();
    }
  });
  document.addEventListener('keydown', (e) => {
    const typing = e.target.matches('input, textarea, select, [contenteditable]');
    const slash = e.key === '/' && !typing && !e.ctrlKey && !e.metaKey && !e.altKey;
    const ctrlK = e.key.toLowerCase() === 'k' && (e.ctrlKey || e.metaKey);
    if (slash || ctrlK) {
      e.preventDefault();
      open();
    }
  });
})();
