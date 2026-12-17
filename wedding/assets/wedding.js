/* slensvik.com/wedding/ — the page's behaviour (2026-12-16).
   The gate asks for a name and greets returning guests; everything a guest types goes to ENEXT's private schema
   `wedding` through api.wedding_* (sql/wedding.sql, runbook docs/wedding.md). The browser keeps only the guest's
   token and name (localStorage wedding.guest), the language, the theme and the chosen origin. */
(function () {
  'use strict';
  const API = 'https://api.slensvik.com/rpc/';
  const WEDDING = Date.UTC(2028, 3, 18, 2, 0, 0);          // 10:00 in Luoyang (UTC+8)
  const PHOTOS = [];                                        // { src: 'photos/x.jpg', alt, caption: {en, zh} }
  const $ = (s, r) => (r || document).querySelector(s);
  const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));
  const html = document.documentElement;
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;

  const store = {
    get(k) { try { return JSON.parse(localStorage.getItem(k)); } catch (e) { return null; } },
    set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch (e) { /* private mode */ } },
    del(k) { try { localStorage.removeItem(k); } catch (e) { /* */ } },
  };
  let lang = html.lang === 'zh-Hans' ? 'zh' : 'en';
  let me = store.get('wedding.guest');                      // { t, n, rsvp? }
  if (!me || typeof me !== 'object') me = null;
  let wall = { wishes: [], sealed: 0 };
  let dragons = null;

  function D(k, vars) {
    const v = (window.WED_DYN[k] || [k, k])[lang === 'zh' ? 1 : 0];
    return v.replace(/\{(\w+)\}/g, (_, x) => (vars && vars[x] != null ? vars[x] : ''));
  }

  async function rpc(fn, body, timeout) {
    const ctl = 'AbortController' in window ? new AbortController() : null;
    const timer = ctl ? setTimeout(() => ctl.abort(), timeout || 9000) : 0;
    try {
      const r = await fetch(API + fn, body === undefined ? { signal: ctl && ctl.signal } : {
        method: 'POST', headers: { 'Content-Type': 'text/plain' }, body: JSON.stringify(body), signal: ctl && ctl.signal,
      });
      if (!r.ok) return { ok: false, error: 'http' };
      return await r.json();
    } catch (e) {
      return { ok: false, error: 'network' };
    } finally { clearTimeout(timer); }
  }

  // ── language ──────────────────────────────────────────────────────────────────────────────────────────────────
  const origText = new Map(), origAttr = new Map();
  function applyLang() {
    html.lang = lang === 'zh' ? 'zh-Hans' : 'en';
    $$('[data-t]').forEach(el => {
      if (!origText.has(el)) origText.set(el, el.innerHTML);
      const zh = window.WED_ZH[el.dataset.t];
      el.innerHTML = lang === 'zh' && zh != null ? zh : origText.get(el);
    });
    $$('[data-ta]').forEach(el => {
      el.dataset.ta.split(';').forEach(pair => {
        const [attr, key] = pair.split(':');
        const id = attr;
        if (!origAttr.has(el)) origAttr.set(el, {});
        const o = origAttr.get(el);
        if (!(id in o)) o[id] = el.getAttribute(attr) || '';
        const zh = window.WED_ZH[key];
        el.setAttribute(attr, lang === 'zh' && zh != null ? zh : o[id]);
      });
    });
    document.title = lang === 'zh' ? 'Jonas & Yifan · 2028年4月18日 · 洛阳' : 'Jonas & Yifan · 18 April 2028';
  }
  function setLang(l) {
    lang = l; store.set('wedding.lang', l);
    applyLang();
    if (window.Journey) window.Journey.relang();
    greet(); renderRsvpCard(); renderWall(); renderGallery(); wishButton(); stdText(); personalGate();
  }
  $$('[data-lang-toggle]').forEach(b => b.addEventListener('click', () => setLang(lang === 'zh' ? 'en' : 'zh')));

  // ── theme ─────────────────────────────────────────────────────────────────────────────────────────────────────
  function drawThemed() {
    window.Orn.hero($('#heroLand'));
    window.Orn.venue($('#venueIllu'));
  }
  $$('[data-theme-toggle]').forEach(b => b.addEventListener('click', () => {
    const t = html.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
    html.setAttribute('data-theme', t);
    try { localStorage.setItem('wedding.theme', t); } catch (e) { /* */ }
    drawThemed();
  }));
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', (e) => {
    let saved = null; try { saved = localStorage.getItem('wedding.theme'); } catch (x) { /* */ }
    if (saved) return;
    html.setAttribute('data-theme', e.matches ? 'dark' : 'light'); drawThemed();
  });

  // ── the gate ──────────────────────────────────────────────────────────────────────────────────────────────────
  const gate = $('#gate'), form = $('#gateForm'), nameIn = $('#gateName'), err = $('#gateError');
  function ringGeom() {
    const r = $('#gateRing').getBoundingClientRect();
    return { cx: r.left + r.width / 2, cy: r.top + r.height / 2, r: r.width / 2 * (290 / 300) };
  }
  function gateMode() {
    const known = !!(me && me.n);
    $('.gate-new', form).hidden = known;
    $('.gate-back-again', form).hidden = !known;
    if (known) $('#gateWho').textContent = me.n;
  }
  function openGate(instant) {
    if (gate.hidden) return;
    const done = () => {
      gate.hidden = true; html.classList.remove('gate-up');
      if (dragons) dragons.stop();
      const target = location.hash && document.getElementById(location.hash.slice(1));
      if (target) target.scrollIntoView({ behavior: 'instant', block: 'start' });
      $('#main').focus({ preventScroll: true });
    };
    if (instant || reduced) { if (!instant) { gate.classList.add('opening'); setTimeout(done, 520); } else done(); return; }
    if (dragons) dragons.burst();
    gate.classList.add('opening');
    setTimeout(done, 2050);
  }
  form.addEventListener('submit', async (e) => {
    e.preventDefault();
    const n = nameIn.value.replace(/\s+/g, ' ').trim();
    if (n.length < 2) { err.textContent = D('gate.err.name'); err.hidden = false; nameIn.focus(); return; }
    err.hidden = true;
    const btn = $('.gate-go', form); btn.disabled = true;
    const r = await rpc('wedding_hello', { n, l: lang, w: screen.width }, 7000);
    btn.disabled = false;
    if (r.ok) {
      me = { t: r.t, n: r.n }; store.set('wedding.guest', me); afterHello(r);
    } else if (r.error === 'busy') {
      err.textContent = D('gate.err.busy'); err.hidden = false; return;
    } else {
      me = { n, pending: true }; store.set('wedding.guest', me);  // offline: say hello later
      retryHello();
    }
    greet(true);
    showStd('envelope');
  });
  $('#gateEnter').addEventListener('click', () => (store.get('wedding.std') ? openGate() : showStd('envelope')));
  $('#gateNotMe').addEventListener('click', () => {
    me = null; store.del('wedding.guest'); gateMode(); greet();
    nameIn.value = ''; nameIn.focus();
  });

  // a personal link, slensvik.com/wedding/?to=Ingrid, fills in the name and greets them on the gate
  const invited = (() => {
    try { const v = new URLSearchParams(location.search).get('to'); return v ? v.replace(/[\u0000-\u001f<>]/g, '').replace(/\s+/g, ' ').trim().slice(0, 60) : ''; }
    catch (e) { return ''; }
  })();
  function personalGate() {
    const k = $('.gate-kicker');
    if (invited && !(me && me.n)) {
      k.textContent = D('gate.kickerto', { n: invited });
      $('label[for="gateName"]').textContent = D('gate.askto');
      if (!nameIn.value) nameIn.value = invited;
    }
  }
  // phones: while the keyboard is up, the gate moves up and shrinks (CSS .typing) so the field stays in view
  nameIn.addEventListener('focus', () => gate.classList.add('typing'));
  if (window.visualViewport) {
    visualViewport.addEventListener('resize', () => {
      if (visualViewport.height > window.innerHeight * 0.86 && document.activeElement !== nameIn) gate.classList.remove('typing');
    });
  }
  nameIn.addEventListener('blur', () => setTimeout(() => {
    if (document.activeElement !== nameIn && (!window.visualViewport || visualViewport.height > window.innerHeight * 0.86)) gate.classList.remove('typing');
  }, 350));

  let retries = 0;
  function retryHello() {
    if (!me || !me.pending || retries > 6) return;
    setTimeout(async () => {
      retries++;
      const r = await rpc('wedding_hello', { n: me.n, l: lang, w: screen.width });
      if (r.ok) { me = { t: r.t, n: r.n }; store.set('wedding.guest', me); afterHello(r); greet(); } else retryHello();
    }, 15000 * (retries + 1));
  }

  function afterHello(r) {
    if (r.rsvp) me.rsvp = r.rsvp; else delete me.rsvp;
    store.set('wedding.guest', me);
    me.visits = r.visits; me.first = r.first;
    renderRsvpCard(); fillRsvp(); chip();
    const s = $('#wishForm [name=s]'); if (s && !s.value) s.value = me.n;
  }

  function chip() {
    const c = $('#guestChip');
    if (me && me.n) {
      c.hidden = false; $('#guestName').textContent = me.n;
      $('#guestSeal').textContent = (me.n.trim()[0] || '?').toUpperCase();
    } else c.hidden = true;
  }
  function greet(fresh) {
    const h = $('#heroHello');
    if (!me || !me.n) { h.hidden = true; return; }
    h.hidden = false;
    h.textContent = D(fresh || me.first ? 'hello.first' : 'hello.back', { n: me.n });
    chip();
  }

  // ── the save-the-date ─────────────────────────────────────────────────────────────────────────────────────────
  const std = $('#std');
  const RING = '<svg class="cal-ring" viewBox="0 0 46 42" aria-hidden="true"><path d="M28 4C13 1 3 11 4 22c1 12 14 17 25 15 11-2 15-11 13-20C40 8 31 3 19 6"/></svg>';
  function buildCal() {
    const wd = lang === 'zh' ? ['一', '二', '三', '四', '五', '六', '日'] : ['M', 'T', 'W', 'T', 'F', 'S', 'S'];
    let h = `<div class="cal-month">${lang === 'zh' ? '2028年4月' : 'April <small>2028</small>'}</div><div class="cal-grid">`;
    h += wd.map(d => `<span class="wd">${d}</span>`).join('');
    h += '<span></span>'.repeat(5);                         // 1 April 2028 is a Saturday
    for (let d = 1; d <= 30; d++) {
      const dow = (5 + d - 1) % 7;
      h += `<span class="${d === 18 ? 'day18' : dow >= 5 ? 'we' : ''}">${d}${d === 18 ? RING : ''}</span>`;
    }
    $('#stdCal').innerHTML = h + '</div>';
  }
  function stdText() {
    const n = (me && me.n) || invited || '';
    $$('.std-guest').forEach(el => { el.textContent = n.split(' ')[0] || n; });
    $('#stdGoogle').href = 'https://calendar.google.com/calendar/render?action=TEMPLATE&dates=20280418/20280419' +
      '&text=' + encodeURIComponent(D('cal.title')) + '&location=' + encodeURIComponent('Yishui Grand Hotel (洛阳伊水大酒店), Luoyang, China') +
      '&details=' + encodeURIComponent(D('cal.desc'));
    buildCal();
  }
  let stdMode = null, stdTimers = [];
  function showStd(mode) {
    stdMode = mode;
    stdTimers.forEach(clearTimeout); stdTimers = [];
    stdText();
    if (!$('#stdPeony').innerHTML) $('#stdPeony').innerHTML = window.Orn.branch({ seed: 27, colors: ['pink', 'white'], view: '60 20 320 300' });
    std.className = 'std' + (mode === 'card' ? ' revisit opened carded on' : '');
    std.hidden = false;
    $('#stdClose').hidden = mode !== 'card';
    $('#stdEnv').hidden = mode === 'card';
    $('#stdCard').hidden = false;
    $('#stdScroll').scrollTop = 0;
    if (mode === 'card') { html.classList.add('menu-open'); $('#stdClose').focus({ preventScroll: true }); return; }
    gate.classList.add('past');
    requestAnimationFrame(() => requestAnimationFrame(() => std.classList.add('on')));
    stdTimers.push(setTimeout(() => $('#envSeal').focus({ preventScroll: true }), 900));
  }
  function openEnvelope() {
    if (std.classList.contains('open-1')) return;
    const steps = reduced ? [0, 0, 0, 0] : [0, 260, 850, 1750];
    stdTimers.push(setTimeout(() => std.classList.add('open-1'), steps[0]));
    stdTimers.push(setTimeout(() => std.classList.add('open-2'), steps[1]));
    stdTimers.push(setTimeout(() => std.classList.add('open-3'), steps[2]));
    stdTimers.push(setTimeout(() => { std.classList.add('opened', 'carded'); $('#stdEnter').focus({ preventScroll: true }); }, steps[3]));
    store.set('wedding.std', 1);
  }
  function leaveStd(thenOpen) {
    store.set('wedding.std', 1);
    std.classList.remove('on');
    html.classList.remove('menu-open');
    const done = () => { std.hidden = true; std.className = 'std'; };
    if (thenOpen) { setTimeout(done, 450); openGate(); } else setTimeout(done, reduced ? 0 : 300);
  }
  $('#envSeal').addEventListener('click', openEnvelope);
  $('#env').addEventListener('click', (e) => { if (!e.target.closest('#envSeal')) openEnvelope(); });
  $('#stdEnter').addEventListener('click', () => leaveStd(true));
  $('#stdSkip').addEventListener('click', () => leaveStd(true));
  $('#stdClose').addEventListener('click', () => leaveStd(false));
  $('#stdIcs').addEventListener('click', downloadIcs);
  $$('[data-std-open]').forEach(b => b.addEventListener('click', () => { closeMenu(); showStd('card'); }));

  // ── phones: the menu ──────────────────────────────────────────────────────────────────────────────────────────
  const menu = $('#menu'), menuBtn = $('#menuBtn');
  function closeMenu() {
    if (menu.hidden) return;
    menu.classList.remove('on'); menuBtn.setAttribute('aria-expanded', 'false'); html.classList.remove('menu-open');
    setTimeout(() => { if (!menu.classList.contains('on')) menu.hidden = true; }, 260);
  }
  menuBtn.addEventListener('click', () => {
    if (!menu.hidden && menu.classList.contains('on')) { closeMenu(); return; }
    menu.hidden = false; html.classList.add('menu-open'); menuBtn.setAttribute('aria-expanded', 'true');
    requestAnimationFrame(() => menu.classList.add('on'));
  });
  menu.addEventListener('click', (e) => { if (e.target.closest('a')) closeMenu(); });

  // ── countdown ─────────────────────────────────────────────────────────────────────────────────────────────────
  function tickCountdown() {
    let s = Math.max(0, Math.floor((WEDDING - Date.now()) / 1000));
    const d = Math.floor(s / 86400); s -= d * 86400;
    const h = Math.floor(s / 3600); s -= h * 3600;
    const m = Math.floor(s / 60); s -= m * 60;
    const set = (k, v) => { const el = $(`[data-cd="${k}"]`); if (el) el.textContent = v; };
    set('d', d.toLocaleString(lang === 'zh' ? 'zh-CN' : 'en-GB')); set('h', String(h).padStart(2, '0'));
    set('m', String(m).padStart(2, '0')); set('s', String(s).padStart(2, '0'));
  }

  // ── nav scrollspy and reveals ─────────────────────────────────────────────────────────────────────────────────
  function spy() {
    const links = new Map($$('.nav a').map(a => [a.getAttribute('href').slice(1), a]));
    const io = new IntersectionObserver((es) => {
      es.forEach(e => {
        if (!e.isIntersecting) return;
        links.forEach(a => a.classList.remove('on'));
        const a = links.get(e.target.id); if (a) { a.classList.add('on'); a.scrollIntoView({ block: 'nearest', inline: 'nearest' }); }
        $$('.menu-nav a').forEach(m => m.classList.toggle('on', m.getAttribute('href') === '#' + e.target.id));
      });
    }, { rootMargin: '-45% 0px -50% 0px' });
    $$('main > section[id]').forEach(s => io.observe(s));
    const rv = new IntersectionObserver((es) => es.forEach(e => { if (e.isIntersecting) { e.target.classList.add('in'); rv.unobserve(e.target); } }), { rootMargin: '0px 0px -8% 0px' });
    $$('.sec-head, .custom, .tip, .sight, .photo, .datecard, .day-known, .venue-art, .venue-facts, .localmap-wrap, .gallery-empty')
      .forEach(el => { el.classList.add('reveal'); rv.observe(el); });
  }

  // ── RSVP ──────────────────────────────────────────────────────────────────────────────────────────────────────
  const rf = $('#rsvpForm');
  function syncRsvpForm() {
    const a = (rf.querySelector('[name=a]:checked') || {}).value || '';
    rf.dataset.a = a; rf.dataset.party = rf.querySelector('[name=p]').value;
  }
  rf.addEventListener('change', syncRsvpForm);
  function fillRsvp() {
    const r = me && me.rsvp;
    const set = (n, v) => { const el = rf.querySelector(`[name=${n}]`); if (el && v != null) el.value = v; };
    set('n', me && me.n);
    if (r) {
      const a = rf.querySelector(`[name=a][value=${r.a}]`); if (a) a.checked = true;
      set('p', r.p); set('c', r.c); set('f', r.f || ''); set('arr', r.arr); set('dep', r.dep); set('d', r.d); set('ct', r.ct); set('nt', r.nt);
      rf.querySelector('[name=tr]').checked = !!r.tr;
    }
    syncRsvpForm();
  }
  function fmtDate(iso) {
    if (!iso) return '';
    const d = new Date(iso + (iso.length === 10 ? 'T12:00:00' : ''));
    return d.toLocaleDateString(lang === 'zh' ? 'zh-CN' : 'en-GB', { day: 'numeric', month: 'short' });
  }
  function renderRsvpCard(fresh) {
    const card = $('#rsvpCard'), r = me && me.rsvp;
    if (!r) { card.hidden = true; rf.hidden = false; return; }
    card.hidden = false; rf.hidden = true;
    card.classList.toggle('fresh', !!fresh);
    $('#rsvpThanks').textContent = D('rsvp.thanks.' + r.a, { n: (me.n || '').split(' ')[0] });
    const parts = [D('rsvp.a.' + r.a)];
    if (r.a !== 'no') {
      parts.push(r.p > 1 ? D('rsvp.people', { p: r.p }) : D('rsvp.people1'));
      const opt = rf.querySelector(`[name=f] option[value="${r.f || ''}"]`);
      if (r.f && opt) parts.push(D('rsvp.fromx', { f: opt.textContent }));
      if (r.arr && r.dep) parts.push(D('rsvp.dates', { a: fmtDate(r.arr), d: fmtDate(r.dep) }));
      else if (r.arr) parts.push(D('rsvp.arrive', { a: fmtDate(r.arr) }));
      else if (r.dep) parts.push(D('rsvp.leave', { d: fmtDate(r.dep) }));
      if (r.tr) parts.push(D('rsvp.train'));
    }
    $('#rsvpSummary').textContent = parts.join(' · ').replace(/[.…]$/, '') + '. ' + D('rsvp.changed', { d: new Date(r.at).toLocaleDateString(lang === 'zh' ? 'zh-CN' : 'en-GB', { day: 'numeric', month: 'long', year: 'numeric' }) });
  }
  $('#rsvpEdit').addEventListener('click', () => { $('#rsvpCard').hidden = true; rf.hidden = false; fillRsvp(); rf.querySelector('[name=a]:checked, [name=a]').focus(); });
  rf.addEventListener('submit', async (e) => {
    e.preventDefault();
    const st = $('#rsvpStatus'); st.classList.remove('err');
    const fd = new FormData(rf);
    const a = fd.get('a');
    if (!a) { st.textContent = D('rsvp.need'); st.classList.add('err'); return; }
    const name = String(fd.get('n') || '').trim() || (me && me.n) || '';
    if (!me || !me.t) {                                     // no token yet: say hello first
      const h = await rpc('wedding_hello', { n: name || 'Guest', l: lang, w: screen.width });
      if (!h.ok) { st.textContent = D('rsvp.err'); st.classList.add('err'); return; }
      me = { t: h.t, n: h.n }; store.set('wedding.guest', me);
    }
    st.textContent = D('rsvp.sending');
    const body = { t: me.t, n: name, a, p: +fd.get('p') || 1, c: fd.get('c'), f: fd.get('f'), arr: fd.get('arr'), dep: fd.get('dep'),
                   d: fd.get('d'), tr: rf.querySelector('[name=tr]').checked, ct: fd.get('ct'), nt: fd.get('nt'), l: lang };
    const btn = rf.querySelector('[type=submit]'); btn.disabled = true;
    const r = await rpc('wedding_rsvp', body);
    btn.disabled = false;
    if (!r.ok) {
      if (r.error === 'unknown') { store.del('wedding.guest'); me = null; }
      st.textContent = D('rsvp.err'); st.classList.add('err'); return;
    }
    st.textContent = D('rsvp.saved');
    if (name) me.n = name;
    me.rsvp = r.rsvp; store.set('wedding.guest', me);
    chip(); renderRsvpCard(true);
    $('#rsvpCard').scrollIntoView({ behavior: reduced ? 'auto' : 'smooth', block: 'center' });
  });

  // ── the wishing tree ──────────────────────────────────────────────────────────────────────────────────────────
  const pop = $('#treePop');
  function openWish(w, g, at) {
    $('#popKind').textContent = D('kind.' + w.k);
    $('#popBody').textContent = w.b;
    $('#popSign').textContent = '— ' + w.s + ' · ' + new Date(w.at).toLocaleDateString(lang === 'zh' ? 'zh-CN' : 'en-GB', { day: 'numeric', month: 'short', year: 'numeric' });
    const svg = $('#tree svg'), box = $('#tree').getBoundingClientRect(), wrap = $('.tree-wrap').getBoundingClientRect();
    const k = box.width / 600;
    pop.hidden = false;
    const pw = pop.offsetWidth;
    let x = box.left - wrap.left + at[0] * k - pw / 2, y = box.top - wrap.top + at[1] * k + 8;
    x = Math.max(0, Math.min(wrap.width - pw, x));
    if (y + pop.offsetHeight > wrap.height) y = Math.max(0, box.top - wrap.top + at[1] * k - pop.offsetHeight - 60);
    pop.style.left = x + 'px'; pop.style.top = y + 'px';
    $$('.tag.open').forEach(t => t.classList.remove('open')); g.classList.add('open');
    pop.querySelector('.tree-pop-x').focus({ preventScroll: true });
    pop._from = g;
  }
  function closePop() { if (pop.hidden) return; pop.hidden = true; $$('.tag.open').forEach(t => t.classList.remove('open')); if (pop._from) pop._from.focus({ preventScroll: true }); }
  pop.querySelector('.tree-pop-x').addEventListener('click', closePop);
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    closePop(); closeTaxi(); closeMenu();
    if (!std.hidden && stdMode === 'card') leaveStd(false);
  });
  document.addEventListener('click', (e) => { if (!pop.hidden && !pop.contains(e.target) && !e.target.closest('.tag')) closePop(); });

  function renderWall(freshId) {
    const res = window.WishTree.render(wall.wishes, wall.sealed, freshId) || { more: 0 };
    const n = wall.wishes.length, bits = [];
    bits.push(n ? (n === 1 ? D('tree.count1') : D('tree.count', { n })) : D('tree.empty'));
    if (wall.sealed) bits.push(wall.sealed === 1 ? D('tree.sealed1') : D('tree.sealed', { n: wall.sealed }));
    if (res.more) bits.push(D('tree.more', { n: res.more }));
    $('#treeMeta').textContent = bits.join(' · ');
    $('#treeListBtn').hidden = !n;
    const list = $('#wishList');
    $('#treeListBtn').textContent = list.hidden ? D('tree.show') : D('tree.hide');
    if (!list.hidden) renderList();
  }
  function renderList() {
    const list = $('#wishList'); list.textContent = '';
    wall.wishes.slice().reverse().forEach(w => {
      const it = document.createElement('article'); it.className = 'wl-item';
      const k = document.createElement('p'); k.className = 'k'; k.textContent = window.WishTree.GLYPH[w.k] + ' ' + D('kind.' + w.k);
      const b = document.createElement('p'); b.className = 'b'; b.textContent = w.b;
      const s = document.createElement('p'); s.className = 's'; s.textContent = '— ' + w.s;
      it.append(k, b, s); list.appendChild(it);
    });
  }
  $('#treeListBtn').addEventListener('click', () => { const l = $('#wishList'); l.hidden = !l.hidden; renderWall(); });
  async function loadWall() {
    const r = await rpc('wedding_wall');
    if (r && Array.isArray(r.wishes)) { wall = { wishes: r.wishes, sealed: r.sealed || 0 }; renderWall(); }
  }
  function wishButton() {
    const pub = ($('#wishForm [name=pub]:checked') || {}).value !== '0';
    $('#wishSend span').textContent = D(pub ? 'wish.btn.pub' : 'wish.btn.priv');
  }
  $('#wishForm').addEventListener('change', wishButton);
  $('#wishForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const f = e.target, st = $('#wishStatus'); st.classList.remove('err');
    const fd = new FormData(f), b = String(fd.get('b') || '').trim();
    if (!b) { st.textContent = D('wish.need'); st.classList.add('err'); return; }
    if (!me || !me.t) {
      const h = await rpc('wedding_hello', { n: String(fd.get('s') || '').trim() || 'Guest', l: lang, w: screen.width });
      if (!h.ok) { st.textContent = D('rsvp.err'); st.classList.add('err'); return; }
      me = { t: h.t, n: h.n }; store.set('wedding.guest', me);
    }
    const pub = fd.get('pub') !== '0';
    $('#wishSend').disabled = true; st.textContent = D('rsvp.sending');
    const r = await rpc('wedding_wish', { t: me.t, k: fd.get('k'), b, s: fd.get('s'), pub, l: lang });
    $('#wishSend').disabled = false;
    if (!r.ok) { st.textContent = D('rsvp.err'); st.classList.add('err'); return; }
    st.textContent = D(pub ? 'wish.sent.pub' : 'wish.sent.priv');
    f.querySelector('[name=b]').value = '';
    if (pub) {
      wall.wishes.push({ id: r.wish.id, s: r.wish.s, k: r.wish.k, b: r.wish.b, at: r.wish.at });
      renderWall(r.wish.id);
      const g = $(`#tree .tag[data-id="${r.wish.id}"]`);
      if (g) setTimeout(() => g.dispatchEvent(new Event('click')), 900);
    } else { wall.sealed++; renderWall(); }
  });

  // ── photos of us ──────────────────────────────────────────────────────────────────────────────────────────────
  function renderGallery() {
    const g = $('#gallery'); g.textContent = '';
    if (!PHOTOS.length) {
      const d = document.createElement('div'); d.className = 'gallery-empty';
      d.innerHTML = '<div class="frames" aria-hidden="true"><span>喜</span><span>囍</span><span>喜</span></div><div><h3></h3><p></p></div>';
      $('h3', d).textContent = D('us.empty.h'); $('p', d).textContent = D('us.empty.p');
      g.appendChild(d); return;
    }
    PHOTOS.forEach(p => {
      const f = document.createElement('figure'), i = new Image();
      i.src = p.src; i.alt = p.alt || ''; i.loading = 'lazy';
      i.addEventListener('click', () => {
        const lb = document.createElement('div'); lb.className = 'lightbox'; const im = new Image(); im.src = p.src; im.alt = p.alt || '';
        lb.appendChild(im); lb.addEventListener('click', () => lb.remove()); document.body.appendChild(lb);
      });
      f.appendChild(i);
      if (p.caption) { const c = document.createElement('figcaption'); c.textContent = p.caption[lang] || p.caption.en; f.appendChild(c); }
      g.appendChild(f);
    });
  }

  // ── taxi card, calendar, forget, credits ─────────────────────────────────────────────────────────────────────
  const taxi = $('#taxi');
  function closeTaxi() { if (!taxi.hidden) { taxi.hidden = true; $('#taxiBtn').focus(); } }
  $('#taxiBtn').addEventListener('click', () => { taxi.hidden = false; $('#taxiClose').focus(); });
  $('#taxiClose').addEventListener('click', closeTaxi);
  taxi.addEventListener('click', (e) => { if (e.target === taxi) closeTaxi(); });

  function downloadIcs() {
    const esc = (s) => s.replace(/[\\;,]/g, (m) => '\\' + m);
    const ics = ['BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//slensvik.com//wedding//EN', 'CALSCALE:GREGORIAN', 'BEGIN:VEVENT',
      'UID:jonas-yifan-20280418@slensvik.com', 'DTSTAMP:' + new Date().toISOString().replace(/[-:]/g, '').replace(/\.\d+/, ''),
      'DTSTART;VALUE=DATE:20280418', 'DTEND;VALUE=DATE:20280419',
      'SUMMARY:' + esc(D('cal.title')),
      'LOCATION:' + esc('Yishui Grand Hotel (洛阳伊水大酒店), Yishui East Road at Gulong Road, Luolong District, Luoyang, China'),
      'GEO:34.57264;112.48621', 'DESCRIPTION:' + esc(D('cal.desc')), 'URL:https://slensvik.com/wedding/',
      'END:VEVENT', 'END:VCALENDAR'].join('\r\n');
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([ics], { type: 'text/calendar;charset=utf-8' }));
    a.download = 'jonas-yifan-wedding.ics'; document.body.appendChild(a); a.click();
    setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1000);
  }
  $('#icsBtn').addEventListener('click', downloadIcs);

  $('#forgetBtn').addEventListener('click', async () => {
    if (!confirm(D('forget.confirm'))) return;
    if (me && me.t) await rpc('wedding_forget', { t: me.t });
    store.del('wedding.guest'); me = null;
    alert(D('forget.done'));
    location.reload();
  });

  async function credits() {
    try {
      const c = await (await fetch('assets/img/credits.json?v=1')).json();
      const ul = $('#credits'); ul.textContent = '';
      Object.values(c).forEach(x => {
        const li = document.createElement('li'), a = document.createElement('a');
        a.href = x.source; a.target = '_blank'; a.rel = 'noopener'; a.textContent = x.title;
        li.append(a, document.createTextNode(` · ${x.artist} · ${x.license}`)); ul.appendChild(li);
      });
    } catch (e) { /* the credits stay in credits.json */ }
  }

  // ── start ─────────────────────────────────────────────────────────────────────────────────────────────────────
  function start() {
    applyLang();
    window.Orn.ring($('#gateRing'));
    gateMode();
    personalGate();
    setTimeout(() => html.classList.remove('intro'), 3600);
    const deep = location.hash && document.getElementById(location.hash.slice(1));
    if (me && me.n && deep) openGate(true);
    else {
      dragons = window.Dragons.create({ back: $('.gate-back'), front: $('.gate-front'), ring: ringGeom, reduced });
      dragons.start();
      if (!(me && me.n)) setTimeout(() => nameIn.focus({ preventScroll: true }), 400);
    }
    drawThemed();
    $('#peonyLeft').innerHTML = window.Orn.branch({ seed: 4, colors: ['pink', 'white'] });
    $('#peonyRight').innerHTML = window.Orn.branch({ seed: 9, colors: ['red', 'pink'] });
    const art = $('[data-art="peony"]'); if (art) art.innerHTML = window.Orn.branch({ seed: 12, colors: ['coral', 'white'], view: '40 60 300 190', fit: 'xMidYMid slice' });
    const ban = $('[data-art="banquet"]'); if (ban) ban.innerHTML = window.Orn.banquet();
    const ra = $('#rsvpArt'); if (ra) ra.innerHTML = window.Orn.branch({ seed: 21, colors: ['red', 'white'], view: '20 30 340 280', fit: 'xMidYMid slice' });
    window.WishTree.init($('#tree'), { onOpen: openWish });
    window.Journey.init();
    renderGallery(); renderRsvpCard(); fillRsvp(); wishButton(); chip(); greet();
    const s = $('#wishForm [name=s]'); if (s && me && me.n) s.value = me.n;
    tickCountdown(); setInterval(tickCountdown, 1000);
    spy(); loadWall(); credits();
    if (me && me.t) {                                        // a returning guest: log the visit, refresh the RSVP
      rpc('wedding_hello', { t: me.t, l: lang, w: screen.width }).then(r => {
        if (r.ok) { me.n = r.n; me.t = r.t; afterHello(r); gateMode(); greet(); }
        else if (r.error === 'unknown') { store.del('wedding.guest'); me = null; gateMode(); greet(); }
      });
    } else if (me && me.pending) retryHello();
  }
  start();
})();
