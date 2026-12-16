/* The guest book (slensvik.com/wedding/host.html, 2026-12-16): Jonas and Yifan's view of who visited, the RSVPs and
   every message, sealed ones included. One call, api.wedding_host, gated by the host key; only its sha256 is in the
   database. The key comes from the login box or a link's #k=… fragment (never sent anywhere but that call), and is
   kept in this browser's localStorage. Every guest-written value is set with textContent. */
(function () {
  'use strict';
  const API = 'https://api.slensvik.com/rpc/wedding_host';
  const $ = (s) => document.querySelector(s);
  let key = null, data = null;
  try { key = localStorage.getItem('wedding.hostkey'); } catch (e) { /* */ }
  const m = location.hash.match(/k=([A-Za-z0-9_-]{16,})/);
  if (m) { key = m[1]; try { localStorage.setItem('wedding.hostkey', key); } catch (e) { /* */ } history.replaceState(null, '', location.pathname); }

  async function call(body) {
    try {
      const r = await fetch(API, { method: 'POST', headers: { 'Content-Type': 'text/plain' }, body: JSON.stringify(Object.assign({ k: key, qa: $('#showQa').checked }, body)) });
      return await r.json();
    } catch (e) { return { ok: false, error: 'network' }; }
  }
  const FROM = { no: 'Norway', se: 'Sweden', es: 'Spain', pt: 'Portugal', cn: 'China', other: 'Elsewhere' };
  const KIND = { wish: '福 Wish', joke: '笑 Joke', heart: '心 From the heart', advice: '智 Advice' };
  const flag = (cc) => cc && /^[A-Z]{2}$/.test(cc) ? String.fromCodePoint(...[...cc].map(c => 0x1F1E6 + c.charCodeAt(0) - 65)) + ' ' + cc : '';
  const when = (iso) => {
    if (!iso) return '';
    const d = new Date(iso), s = (Date.now() - d) / 1000;
    if (s < 90) return 'just now';
    if (s < 3600) return Math.round(s / 60) + ' min ago';
    if (s < 86400) return Math.round(s / 3600) + ' h ago';
    if (s < 86400 * 7) return Math.round(s / 86400) + ' d ago';
    return d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: '2-digit' });
  };
  const stamp = (iso) => new Date(iso).toLocaleString('en-GB', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' });
  function td(tr, text, cls) { const c = document.createElement('td'); if (cls) c.className = cls; c.textContent = text == null ? '' : String(text); tr.appendChild(c); return c; }

  function render() {
    const G = data.guests, W = data.wishes, live = G.filter(g => !g.hidden && !g.qa);
    const rs = live.filter(g => g.rsvp);
    const heads = (a) => rs.filter(g => g.rsvp.a === a).reduce((n, g) => n + (g.rsvp.p || 1), 0);
    const tiles = [
      [live.length, 'names at the gate'],
      [live.reduce((n, g) => n + g.visits, 0), 'visits'],
      [heads('yes'), 'people coming'],
      [heads('maybe'), 'hoping to come'],
      [rs.filter(g => g.rsvp.a === 'no').length, 'can’t come'],
      [rs.filter(g => g.rsvp.a !== 'no' && g.rsvp.tr).length, 'want the group train'],
      [W.filter(w => w.pub && !w.hidden && !w.qa).length, 'wishes on the tree'],
      [W.filter(w => !w.pub && !w.qa).length, 'sealed letters'],
    ];
    const tb = $('#tiles'); tb.textContent = '';
    for (const [v, l] of tiles) { const d = document.createElement('div'); d.className = 'h-tile'; const b = document.createElement('b'); b.textContent = v; const s = document.createElement('span'); s.textContent = l; d.append(b, s); tb.appendChild(d); }

    $('#gcount').textContent = `${G.length} · newest first`;
    const gb = $('#guests'); gb.textContent = '';
    for (const g of G) {
      const tr = document.createElement('tr'); if (g.qa) tr.classList.add('qa'); if (g.hidden) tr.classList.add('hid');
      td(tr, g.n, 'n');
      const r = g.rsvp, c = document.createElement('td'), p = document.createElement('span');
      p.className = 'pill ' + (r ? r.a : 'none'); p.textContent = r ? { yes: 'Coming', maybe: 'Maybe', no: 'No' }[r.a] : 'not yet'; c.appendChild(p); tr.appendChild(c);
      td(tr, r && r.a !== 'no' ? r.p + (r.c ? ' (' + r.c + ')' : '') : '', 'num');
      td(tr, r && r.f ? FROM[r.f] || r.f : '');
      td(tr, r && (r.arr || r.dep) ? `${r.arr || '…'} → ${r.dep || '…'}${r.tr ? ' · group train' : ''}` : (r && r.tr ? 'group train' : ''));
      td(tr, r && r.d); td(tr, r && r.ct); td(tr, r && r.nt);
      td(tr, g.visits, 'num'); td(tr, when(g.seen), 'muted'); td(tr, when(g.since), 'muted');
      td(tr, flag(g.country)); td(tr, [g.device, g.os, g.app].filter(Boolean).join(' · '), 'muted');
      const a = document.createElement('td'), btn = document.createElement('button');
      btn.textContent = g.hidden ? 'Show' : 'Hide';
      btn.addEventListener('click', () => act(g.hidden ? 'show_guest' : 'hide_guest', g.id));
      a.appendChild(btn); tr.appendChild(a);
      gb.appendChild(tr);
    }

    $('#wcount').textContent = `${W.length} · ${W.filter(w => !w.pub).length} sealed`;
    const wb = $('#wishes'); wb.textContent = '';
    if (!W.length) { const p = document.createElement('p'); p.className = 'h-note'; p.textContent = 'No messages yet.'; wb.appendChild(p); }
    for (const w of W) {
      const d = document.createElement('article'); d.className = 'h-w' + (w.pub ? '' : ' sealed') + (w.hidden ? ' hid' : '');
      const k = document.createElement('p'); k.className = 'k'; k.textContent = (KIND[w.k] || w.k) + (w.pub ? ' · on the tree' : ' · sealed') + (w.qa ? ' · test' : '') + (w.hidden ? ' · hidden' : '');
      const b = document.createElement('p'); b.className = 'b'; b.textContent = w.b;
      const s = document.createElement('p'); s.className = 's'; s.textContent = '— ' + w.s + ' · ' + stamp(w.at);
      const acts = document.createElement('div'); acts.className = 'acts';
      if (w.pub) { const h = document.createElement('button'); h.textContent = w.hidden ? 'Put back on the tree' : 'Take off the tree'; h.addEventListener('click', () => act(w.hidden ? 'show_wish' : 'hide_wish', w.id)); acts.appendChild(h); }
      const del = document.createElement('button'); del.textContent = 'Delete';
      del.addEventListener('click', () => { if (confirm('Delete this message for good?')) act('delete_wish', w.id); });
      acts.appendChild(del);
      d.append(k, b, s, acts); wb.appendChild(d);
    }

    const vb = $('#visits'); vb.textContent = '';
    for (const v of data.visits) {
      const row = document.createElement('div'), t = document.createElement('time'), who = document.createElement('span');
      t.textContent = stamp(v.at);
      who.textContent = `${v.n}${v.loads > 1 ? ` · ${v.loads} page loads` : ''} · ${[flag(v.country), v.device, v.os, v.app].filter(Boolean).join(' · ')}${v.qa ? ' · test' : ''}`;
      row.append(t, who); vb.appendChild(row);
    }
  }

  async function load(body) {
    const r = await call(body || {});
    if (!r.ok) {
      if (r.error === 'key') { try { localStorage.removeItem('wedding.hostkey'); } catch (e) { /* */ } key = null; showLogin('That key did not work.'); }
      return false;
    }
    data = r; $('#login').hidden = true; $('#app').hidden = false; render(); return true;
  }
  async function act(op, id) { await load({ op, id }); }
  function showLogin(msg) { $('#app').hidden = true; $('#login').hidden = false; $('#loginErr').textContent = msg || ''; $('#key').focus(); }

  $('#login').addEventListener('submit', async (e) => {
    e.preventDefault(); key = $('#key').value.trim();
    if (await load()) { try { localStorage.setItem('wedding.hostkey', key); } catch (x) { /* */ } }
  });
  $('#showQa').addEventListener('change', () => load());
  $('#refresh').addEventListener('click', () => load());
  $('#logout').addEventListener('click', () => { try { localStorage.removeItem('wedding.hostkey'); } catch (e) { /* */ } key = null; data = null; showLogin(); });
  $('#csv').addEventListener('click', () => {
    if (!data) return;
    const q = (v) => '"' + String(v == null ? '' : v).replace(/"/g, '""') + '"';
    const rows = [['name', 'rsvp', 'party', 'companions', 'from', 'arrive', 'depart', 'group_train', 'diet', 'contact', 'note', 'visits', 'first_seen', 'last_seen', 'country', 'device', 'os', 'app', 'test', 'hidden']];
    for (const g of data.guests) {
      const r = g.rsvp || {};
      rows.push([g.n, r.a, r.p, r.c, r.f, r.arr, r.dep, r.tr, r.d, r.ct, r.nt, g.visits, g.since, g.seen, g.country, g.device, g.os, g.app, g.qa, g.hidden]);
    }
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob(['﻿' + rows.map(r => r.map(q).join(',')).join('\r\n')], { type: 'text/csv;charset=utf-8' }));
    a.download = 'wedding-guests.csv'; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1000);
  });
  setInterval(() => { if (data && !document.hidden) load(); }, 60000);

  if (key) load().then(ok => { if (!ok && $('#app').hidden) showLogin(key ? 'Could not reach the server. Try again in a moment.' : 'That key did not work.'); });
  else showLogin();
})();
