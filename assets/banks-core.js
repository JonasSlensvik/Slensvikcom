/* Banks · core (2026-12-02): what every part of banks.html shares.
   - The scope: the Nordics or one country. Every Nordic-wide view follows it (the map's focus, market shares, the home
     markets, the reporting season, the league, capital and models); Norway in depth folds away outside Norway. It is set
     in the rail, by clicking a country on the map, or with ?c=SE in the URL, and the browser remembers it.
   - The bank drawer: one bank's profile slides in from the right wherever the bank was clicked, so the page keeps its
     place. #bank=<LEI> (or #bank=key:<report key> for a bank outside the EBA hub) opens it on load.
   - One tooltip, the number formats, and a request cache: several parts of the page read the same tables.
   Loaded before the other bank scripts: banks-nordic.js (map, markets, results, league, the profile), banks-models.js
   (capital and models for every bank and IRB entity), banks-norway.js (Norway in depth). */
(() => {
  const API = 'https://api.slensvik.com/';
  const cache = new Map();
  function get(p) {
    if (!cache.has(p)) cache.set(p, window.INTEL ? INTEL.safeGet(p)
      : fetch(API + p).then((r) => r.ok ? r.json() : null).catch(() => null));
    return cache.get(p);
  }
  const $ = (s, r = document) => r.querySelector(s);
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const ok = (v) => v != null && v !== '' && isFinite(v);
  const nb = (v, dp = 0) => !ok(v) ? '—' : (+v).toLocaleString('nb-NO', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const pct = (v, dp = 1) => !ok(v) ? '—' : nb(v * 100, dp) + ' %';                    // fractions in, percent out
  const pp = (v, dp = 1) => !ok(v) ? '—' : (v >= 0 ? '+' : '−') + nb(Math.abs(v) * 100, dp) + ' pp';
  const sp = (v, dp = 1) => !ok(v) ? '—' : (v >= 0 ? '+' : '−') + nb(Math.abs(v) * 100, dp) + ' %';
  const eur = (v, dp) => !ok(v) ? '—' : Math.abs(v) >= 1e12 ? 'EUR ' + nb(v / 1e12, dp ?? 2) + ' tn'
    : Math.abs(v) < 1e9 ? 'EUR ' + nb(v / 1e6, dp ?? 0) + ' m' : 'EUR ' + nb(v / 1e9, dp ?? (Math.abs(v) < 1e10 ? 1 : 0)) + ' bn';
  const bnv = (v, dp) => !ok(v) ? '—' : nb(v / 1e9, dp ?? (Math.abs(v) < 1e10 ? 1 : 0));
  const sum = (a) => a.reduce((s, x) => s + (ok(x) ? +x : 0), 0);
  const median = (a) => { const s = a.filter(ok).map(Number).sort((x, y) => x - y); if (!s.length) return null; const m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
  const dl = (d) => d ? new Date(d + 'T00:00:00Z').toLocaleString('en-GB', { month: 'short', year: 'numeric', timeZone: 'UTC' }) : '—';
  const dlong = (d) => d ? new Date(d + 'T00:00:00Z').toLocaleString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' }) : '—';

  const NORDIC = ['NO', 'SE', 'DK', 'FI', 'IS'];
  const SCOPES = ['ALL', ...NORDIC];
  const CNAME = { NO: 'Norway', SE: 'Sweden', DK: 'Denmark', FI: 'Finland', IS: 'Iceland', ALL: 'the Nordics', NORDIC: 'the Nordics' };

  // ── the scope ──────────────────────────────────────────────────────────────────────────────────────────────────
  let scope = 'ALL';
  const subs = [];
  function readScope() {
    const q = (new URLSearchParams(location.search).get('c') || '').toUpperCase();
    let s = SCOPES.includes(q) ? q : null;
    if (!s) try { s = localStorage.getItem('bk.scope'); } catch (_) { s = null; }
    scope = SCOPES.includes(s) ? s : 'ALL';
  }
  function paintScope() {
    document.documentElement.dataset.scope = scope;
    document.querySelectorAll('[data-scope]').forEach((b) => {
      const on = b.dataset.scope === scope;
      b.classList.toggle('on', on); b.setAttribute('aria-pressed', on);
    });
  }
  function setScope(c, why) {
    c = String(c || 'ALL').toUpperCase();
    if (c === 'NORDIC') c = 'ALL';
    if (!SCOPES.includes(c) || c === scope) return;
    scope = c;
    try { localStorage.setItem('bk.scope', c); } catch (_) {}
    try {
      const u = new URL(location.href);
      if (c === 'ALL') u.searchParams.delete('c'); else u.searchParams.set('c', c);
      history.replaceState(history.state, '', u);
    } catch (_) {}
    paintScope();
    for (const f of subs) { try { f(c, why); } catch (e) { console.error(e); } }
  }
  const onScope = (f) => { subs.push(f); };
  const inScope = (country) => scope === 'ALL' || country === scope;
  const scopeName = (c = scope) => c === 'ALL' ? 'the Nordics' : CNAME[c] || c;

  // ── one tooltip for the page ───────────────────────────────────────────────────────────────────────────────────
  let TT;
  function tip(html, ev) {
    if (!TT) { TT = document.createElement('div'); TT.className = 'bk-tt'; TT.setAttribute('role', 'tooltip'); document.body.appendChild(TT); }
    if (!html || !ev) { TT.style.display = 'none'; return; }
    TT.innerHTML = html; TT.style.display = 'block';
    const w = TT.offsetWidth, h = TT.offsetHeight, vw = window.innerWidth, vh = window.innerHeight;
    TT.style.left = Math.max(6, Math.min(vw - w - 8, ev.clientX + 14)) + 'px';
    TT.style.top = (ev.clientY + h + 20 > vh ? Math.max(6, ev.clientY - h - 12) : ev.clientY + 14) + 'px';
  }
  // elements carrying data-tip="key" ask fn(key, el) for their tooltip; keyboard focus shows it too
  function bindTips(root, fn) {
    root.addEventListener('pointermove', (e) => { const el = e.target.closest('[data-tip]'); tip(el && root.contains(el) ? fn(el.dataset.tip, el) : null, e); });
    root.addEventListener('pointerleave', () => tip(null));
    root.addEventListener('focusin', (e) => {
      const el = e.target.closest('[data-tip]'); if (!el) return;
      const r = el.getBoundingClientRect(); tip(fn(el.dataset.tip, el), { clientX: r.left + 10, clientY: r.bottom });
    });
    root.addEventListener('focusout', () => tip(null));
  }
  window.addEventListener('scroll', () => { if (TT && TT.style.display === 'block') TT.style.display = 'none'; }, { passive: true });

  // ── the bank drawer ────────────────────────────────────────────────────────────────────────────────────────────
  const DR = { el: null, body: null, scrim: null, render: null, want: null, back: null, id: null };
  function drawer() {
    if (DR.el) return DR;
    DR.scrim = document.createElement('div'); DR.scrim.className = 'bk-scrim';
    DR.el = document.createElement('aside');
    DR.el.className = 'bk-drawer'; DR.el.setAttribute('role', 'dialog'); DR.el.setAttribute('aria-modal', 'true');
    DR.el.setAttribute('aria-label', 'Bank profile'); DR.el.setAttribute('aria-hidden', 'true'); DR.el.tabIndex = -1;
    DR.el.innerHTML = '<div class="bk-dr-bar"><span class="bk-dr-crumb">Bank profile</span><button type="button" class="bk-dr-x" aria-label="Close the profile">×</button></div><div class="bk-dr-body"></div>';
    document.body.append(DR.scrim, DR.el);
    DR.body = DR.el.querySelector('.bk-dr-body');
    DR.scrim.addEventListener('click', closeBank);
    DR.el.querySelector('.bk-dr-x').addEventListener('click', closeBank);
    return DR;
  }
  function openBank(id) {
    if (!id) return;
    if (!DR.render) { DR.want = id; return; }                // the profile renderer registers itself once its data is in
    drawer();
    if (!DR.el.classList.contains('open')) DR.back = document.activeElement;
    DR.id = id;
    DR.el.classList.add('open'); DR.scrim.classList.add('open'); DR.el.setAttribute('aria-hidden', 'false');
    document.documentElement.classList.add('bk-locked');
    DR.el.scrollTop = 0;
    try { history.replaceState(history.state, '', '#bank=' + id); } catch (_) {}
    tip(null);
    try { DR.render(id, DR.body); } catch (e) { console.error(e); DR.body.innerHTML = '<div class="empty">This profile could not be drawn</div>'; }
    setTimeout(() => DR.el.querySelector('.bk-dr-x').focus({ preventScroll: true }), 30);
  }
  function closeBank() {
    if (!DR.el || !DR.el.classList.contains('open')) return;
    DR.el.classList.remove('open'); DR.scrim.classList.remove('open'); DR.el.setAttribute('aria-hidden', 'true');
    document.documentElement.classList.remove('bk-locked');
    DR.id = null;
    if (/^#bank=/.test(location.hash)) try { history.replaceState(history.state, '', location.pathname + location.search); } catch (_) {}
    if (DR.back && DR.back.focus) DR.back.focus({ preventScroll: true });
    if (DR.onClose) try { DR.onClose(); } catch (_) {}
  }
  function setProfile(fn, onClose) {                          // banks-nordic.js: render(id, host)
    DR.render = fn; DR.onClose = onClose;
    const want = DR.want || hashBank();
    DR.want = null;
    if (want) openBank(want);
  }
  const hashBank = () => { const m = /#bank=([^&]+)/.exec(location.hash); return m ? decodeURIComponent(m[1]) : null; };
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeBank(); });
  window.addEventListener('hashchange', () => { const id = hashBank(); if (id && id !== DR.id) openBank(id); });
  // anything on the page marked data-bank opens that bank
  document.addEventListener('click', (e) => {
    const el = e.target.closest('[data-bank]');
    if (!el || e.target.closest('a[href]:not([data-bank])')) return;
    e.preventDefault(); openBank(el.dataset.bank);
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    const el = e.target.closest && e.target.closest('[data-bank]');
    if (!el || /^(A|BUTTON|INPUT)$/.test(e.target.tagName) && !e.target.dataset.bank) return;
    e.preventDefault(); openBank(el.dataset.bank);
  });

  // ── the rail: scope buttons, scrollspy ─────────────────────────────────────────────────────────────────────────
  function initRail() {
    document.querySelectorAll('[data-scope]').forEach((b) => b.addEventListener('click', () => setScope(b.dataset.scope, 'rail')));
    const links = [...document.querySelectorAll('#rail .rail-links a')];
    if (!('IntersectionObserver' in window) || !links.length) return;
    const vis = new Map();
    const io = new IntersectionObserver((es) => {
      for (const e of es) vis.set(e.target.id, e.isIntersecting ? e.intersectionRatio : 0);
      let best = null, br = 0; for (const [id, r] of vis) if (r > br) { br = r; best = id; }
      links.forEach((a) => a.classList.toggle('on', a.getAttribute('href') === '#' + best));
    }, { threshold: [0, 0.05, 0.15, 0.4], rootMargin: '-60px 0px -45% 0px' });
    for (const a of links) { const s = document.getElementById(a.getAttribute('href').slice(1)); if (s) io.observe(s); }
  }

  readScope();
  const start = () => { paintScope(); initRail(); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();

  window.BK = { API, get, $, esc, ok, nb, pct, pp, sp, eur, bnv, sum, median, dl, dlong, NORDIC, CNAME,
    get scope() { return scope; }, setScope, onScope, inScope, scopeName,
    tip, bindTips, openBank, closeBank, setProfile, drawer: () => drawer() };
})();
