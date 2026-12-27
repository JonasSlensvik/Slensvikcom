/* ═══════════════════════════════════════════════════════════════════════════
   INTEL.JS — slensvik.com shared utilities
   ─────────────────────────────────────────────────────────────────────────────
   Load with <script src="assets/intel.js"></script> AFTER Chart.js (if the
   page uses charts) and BEFORE page scripts. No modules, no build step.

   Exposes a single global: window.INTEL
     INTEL.API                  'https://api.slensvik.com'
     INTEL.safeGet(path)        fetch `${API}/${path}` → parsed JSON, or null
                                on any network/HTTP error (never throws)
     INTEL.fmtNum(v, dp=2)      1,234.50, the site is in English, '—' for null/NaN
     INTEL.fmtPct(v, dp=2)      signed percent '+1.23%' / '−0.45%', '—' null
     INTEL.fmtNOK(v, dp=0)      'NOK 12 345', '—' for null
     INTEL.fmtCompact(v)        1 234 → '1.2k', 3 400 000 → '3.4M'
     INTEL.dossierHref(isin)    'dossier.html?isin=NO0010096985'
     INTEL.tkLink(isin, label)  '<a class="tk-link" …>label</a>' — ticker
                                cross-link to the company dossier page;
                                stops propagation so row onclick still works
     INTEL.chartDefaults()      applies shared Chart.js defaults (Plex Mono,
                                slate ticks, bg2 tooltips) — call once before
                                creating charts; no-op if Chart undefined
     INTEL.liveNumber(el, v)    living-number setter: first call just writes
                                the text; later calls odometer-roll the digits
                                that changed and flash a green/red afterglow
                                by numeric direction. Reduced-motion → plain
                                textContent. Always safe to call in render
                                loops (no-op when the value is unchanged).
     INTEL.openPalette()        opens the ⌘K command palette (also bound to
                                Cmd/Ctrl+K and `/` site-wide; fuzzy search
                                over tickers + site pages)
     INTEL.mood                 market-mood scalar in [-1, 1] (breadth from
                                /market_pulse; 0 until the fetch lands) —
                                also drives the --mood-rgb/--mood-a CSS vars

   Motion system (auto-initialised on DOMContentLoaded, all gated on
   prefers-reduced-motion): ambient grid/scanline layer with scroll parallax,
   staggered .panel/.kpi-strip/.sec-head reveal, market-mood accent tinting.

   Nav injection: on DOMContentLoaded a <nav class="site-nav"> with the main
   pages and an All pages panel (PAGES) is rendered into the element marked
   [data-intel-nav] (place one inside the page topbar). If no mount exists, nav injection is skipped — pages
   opt in explicitly. Current page gets .active.
   ═══════════════════════════════════════════════════════════════════════ */
(function () {
  'use strict';

  const API = 'https://api.slensvik.com';

  /* ── the site's pages: one list for the nav (top: always a link), the All pages panel and ⌘K. Unlisted pages stay out. ── */
  const PAGES = [
    { href: 'index.html',       label: 'Terminal',    glyph: '◇', group: 'Oslo stocks', top: true, note: 'Front page: what changed, the market today, what comes next' },
    { href: 'radar.html',       label: 'Radar',       glyph: '▣', group: 'Oslo stocks', top: true, note: 'Which coming reports are set up to disappoint, and our models against the price' },
    { href: 'dossier.html',     label: 'Dossier',     glyph: '◈', group: 'Oslo stocks', top: true, note: 'One company: its next report, model, price, peers and news' },
    { href: 'portfolio.html',   label: 'Portfolio',   glyph: '▤', group: 'Oslo stocks', top: true, note: 'Your holdings live, their risk and every dividend' },
    { href: 'dark.html',        label: 'Dark pool',   glyph: '◍', group: 'Oslo stocks', note: 'Every off-book print of the last 90 days' },
    { href: 'galton.html',      label: 'Galton',      glyph: '◆', group: 'Oslo stocks', note: 'A weekly long-short book, live since June' },
    { href: 'world.html',       label: 'World',       glyph: '⊕', group: 'World and rates', top: true, note: 'Markets, central banks, conflict, shipping and Norway, on a globe' },
    { href: 'banks.html',       label: 'Banks',       glyph: '◧', group: 'World and rates', top: true, note: 'Every Nordic bank: results, capital, models and prices' },
    { href: 'playbooks.html',   label: 'Playbooks',   glyph: '☷', group: 'World and rates', note: 'What can be seen in each industry before the companies report' },
    { href: 'fastrente.html',   label: 'Fastrente',   glyph: '▥', group: 'World and rates', note: 'Should you lock your student-loan rate this time?' },
    { href: 'learn.html',       label: 'Learn',       glyph: '✦', group: 'More', note: 'Courses on models you can take apart' },
    { href: 'traffic.html',     label: 'Traffic',     glyph: '◉', group: 'More', note: 'Who reads the site' },
  ];

  /* ── density mode (COMFORT ⇄ COMPACT) ──────────────────────────────────
     Applied immediately (intel.js loads synchronously before first paint)
     so a compact reader never sees a comfort-spaced flash. The CSS lives in
     intel.css under html[data-density="compact"]. */
  const DENSITY_KEY = 'intel_density_v1';
  function applyDensity(mode) {
    if (mode === 'compact') document.documentElement.setAttribute('data-density', 'compact');
    else document.documentElement.removeAttribute('data-density');
  }
  let density = 'comfort';
  try { if (localStorage.getItem(DENSITY_KEY) === 'compact') density = 'compact'; } catch (e) {}
  applyDensity(density);
  function toggleDensity() {
    density = density === 'compact' ? 'comfort' : 'compact';
    try { localStorage.setItem(DENSITY_KEY, density); } catch (e) {}
    applyDensity(density);
    document.querySelectorAll('.sn-density').forEach(b => {
      b.setAttribute('aria-pressed', density === 'compact' ? 'true' : 'false');
      b.textContent = density === 'compact' ? 'COMPACT' : 'COMFORT';
    });
  }

  /* fetch-with-fallback: resolves to parsed JSON or null, never throws */
  async function safeGet(path) {
    try {
      const r = await fetch(`${API}/${path}`, { headers: { Accept: 'application/json' } });
      if (!r.ok) return null;
      return await r.json();
    } catch (e) { return null; }
  }

  // one request per path and page load: sections that read the same table share it. A failure is not kept.
  const ONCE = new Map();
  function once(path) {
    if (!ONCE.has(path)) ONCE.set(path, safeGet(path).then((r) => { if (r == null) ONCE.delete(path); return r; }));
    return ONCE.get(path);
  }
  // every listed stock, one row each: ENEXT's ready-made copy (sql/stock_overview_now.sql, refreshed every 15 min, ~0.1 s),
  // else the live view it is made from (~2 s; always all rows, a filter on it is slower).
  // Kept for the tab's session for 15 minutes: the prices in it change once a day, and going from page to page is then instant.
  const OV_KEY = 'intel_overview_v1';
  let ov = null;
  function overview() {
    if (ov) return ov;
    try { const c = JSON.parse(sessionStorage.getItem(OV_KEY) || 'null'); if (c && Date.now() - c.t < 9e5 && c.rows.length > 20) return (ov = Promise.resolve(c.rows)); } catch (e) { /* storage blocked */ }
    ov = safeGet('stock_overview_now?select=*').then((rows) => rows && rows.length > 20 ? rows : safeGet('stock_overview?select=*')).then((rows) => {
      if (!rows) { ov = null; return rows; }
      try { sessionStorage.setItem(OV_KEY, JSON.stringify({ t: Date.now(), rows })); } catch (e) { /* full or blocked */ }
      return rows;
    });
    return ov;
  }

  /* The exchange shouts company names and cuts them at 18 characters. NAMES has the cut ones in full, by ticker. */
  const NAMES = { GJF: 'Gjensidige', WAWI: 'Wallenius Wilhelmsen', PROT: 'Protector Forsikring', NOD: 'Nordic Semiconductor', OET: 'Okeanis Eco Tankers', WWI: 'Wilh. Wilhelmsen A', WWIB: 'Wilh. Wilhelmsen B',
    SWON: 'SoftwareOne', NONG: 'SpareBank 1 Nord-Norge', PUBLI: 'Public Property Invest', NAS: 'Norwegian', MPCC: 'MPC Container Ships', AFK: 'Arendals Fossekompani', COSH: 'Constellation Oil Services', PLSV: 'Paratus Energy Services',
    KCC: 'Klaveness Combination Carriers', RING: 'SpareBank 1 Ringerike Hadeland', LINK: 'Link Mobility', CLOUD: 'Cloudberry Clean Energy', GKP: 'Gulf Keystone Petroleum', OUTLT: 'Outlet Group', HELG: 'SpareBank 1 Helgeland',
    SNM: 'ShaMaran Petroleum', ENH: 'SED Energy', ANDF: 'Andfjord Salmon', IWS: 'Integrated Wind Solutions', ENVIP: 'Envipco', NOAP: 'Nordic Aqua Partners', DFENS: 'Fjord Defence', KOA: 'Kongsberg Automotive', MDATA: 'Magnora Data Center',
    XPLRA: 'Xplora Technologies', AZT: 'ArcticZymes Technologies', ROMER: 'Romerike Sparebank', NYKD: 'Nykode Therapeutics', VVL: 'Voss Veksel- og Landmandsbank', AFISH: 'Arctic Fish', WEST: 'Western Bulk Chartering', JIN: 'Jinhui Shipping',
    GENT: 'Gentian Diagnostics', KING: 'The Kingfish Company', SB68: 'Sparebank 68° Nord', GEOS: 'Golden Energy Offshore', NTG: 'Nordic Technology Group', CAPSL: 'Capsol Technologies', BCS: 'Bergen Carbon Solutions', ELABS: 'Elliptic Laboratories',
    HUDL: 'Huddlestock Fintech', FFSB: 'Flekkefjord Sparebank', NBX: 'Norwegian Block Exchange', AIX: 'Ayfie International', HSPG: 'Høland og Setskog Sparebank', ABTEC: 'Aqua Bio Technology', MPCES: 'MPC Energy Solutions', EMGS: 'Electromagnetic Geoservices',
    IOX: 'Interoil Exploration and Production', SB1NO: 'SpareBank 1 Sør-Norge', MING: 'SpareBank 1 SMN', SPOL: 'SpareBank 1 Østlandet', SOAG: 'SpareBank 1 Østfold Akershus', SNOR: 'SpareBank 1 Nordmøre', DNB: 'DNB', BALT: 'Baltic Sea Properties' };
  const CAPS = /^(ABG|AF|BP|BW|CMB|DNB|DNO|DOF|LPG|MPC|SED|ADS|SMN|TGS|AKVA|SATS|KID|ASA|AS|SE|PLC|II|B2|S\.D\.|ETC)$/i;
  function niceName(name, ticker) {
    if (ticker && NAMES[ticker]) return NAMES[ticker];
    const s = String(name || '').trim(); if (!s || s !== s.toUpperCase()) return s;      // already written properly
    return s.replace(/ (ASA|LTD\.?|LIMITED|PLC)$/i, '').split(' ').map((w) => CAPS.test(w) ? w : w.toLowerCase().replace(/(^|[-.(/])([a-zæøåäöüé])/g, (m, a, b) => a + b.toUpperCase())).join(' ');
  }

  /* ── formatters (1,234.50 since 2026-12-27: half the site already wrote it so; em-dash for missing) ── */
  const fmtNum = (v, dp = 2) =>
    (v == null || isNaN(v)) ? '—'
      : (+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });

  const fmtPct = (v, dp = 2) =>
    (v == null || isNaN(v)) ? '—'
      : (v >= 0 ? '+' : '−') + Math.abs(+v).toFixed(dp) + '%';

  const fmtNOK = (v, dp = 0) =>
    (v == null || isNaN(v)) ? '—' : 'NOK ' + fmtNum(v, dp);

  const fmtCompact = (v) => {
    if (v == null || isNaN(v)) return '—';
    const a = Math.abs(v);
    if (a >= 1e9) return (v / 1e9).toFixed(1) + 'B';
    if (a >= 1e6) return (v / 1e6).toFixed(1) + 'M';
    if (a >= 1e3) return (v / 1e3).toFixed(1) + 'k';
    return String(Math.round(v * 100) / 100);
  };

  /* ── company dossier cross-links ── */
  const dossierHref = (isin) => 'dossier.html?isin=' + encodeURIComponent(isin || '');
  const selskapHref = dossierHref;   // deprecated alias — old callers keep working

  // Inline anchor for ticker cells living inside clickable rows: stops
  // propagation so the row's own onclick (drill-down etc.) is not triggered.
  const tkLink = (isin, label) =>
    isin
      ? `<a class="tk-link" href="${dossierHref(isin)}" title="Open company dossier" onclick="event.stopPropagation()">${label}</a>`
      : (label || '—');

  /* ── shared Chart.js defaults ── */
  function chartDefaults() {
    if (typeof Chart === 'undefined') return;
    Chart.defaults.color = '#5a6377';
    Chart.defaults.borderColor = 'rgba(255,255,255,0.06)';
    Chart.defaults.font.family = "'IBM Plex Mono', monospace";
    Chart.defaults.font.size = 10;
    Chart.defaults.plugins.tooltip.backgroundColor = '#11161f';
    Chart.defaults.plugins.tooltip.borderColor = 'rgba(255,255,255,0.12)';
    Chart.defaults.plugins.tooltip.borderWidth = 1;
    Chart.defaults.plugins.tooltip.titleColor = '#e8eef7';
    Chart.defaults.plugins.tooltip.bodyColor = '#a4adbf';
    Chart.defaults.plugins.tooltip.padding = 10;
    Chart.defaults.plugins.tooltip.cornerRadius = 4;
    Chart.defaults.plugins.legend.labels.boxWidth = 12;
  }

  /* ═══ MOTION & DEPTH SYSTEM ═══════════════════════════════════════════ */

  const REDUCE = !!(window.matchMedia &&
    window.matchMedia('(prefers-reduced-motion: reduce)').matches);

  const escHtml = (s) => String(s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');

  /* ── living numbers: odometer roll + direction afterglow ──────────────── */
  function lnVal(s) {
    const m = String(s).replace(/−/g, '-').replace(/[\s  ]/g, '')
      .replace(/,/g, '').match(/-?\d+(?:\.\d+)?/);
    return m ? parseFloat(m[0]) : NaN;
  }
  function liveNumber(el, next) {
    if (!el) return;
    next = String(next);
    const prev = el.dataset.ln;
    if (prev === next) return;
    el.dataset.ln = next;
    if (prev == null || REDUCE) { el.textContent = next; return; }
    const a = lnVal(prev), b = lnVal(next);
    const dir = (isNaN(a) || isNaN(b)) ? 0 : Math.sign(b - a);
    // roll only the characters that changed (aligned from the right, where
    // numbers move); unchanged prefix stays perfectly still
    const off = prev.length - next.length;
    let html = '', rolled = 0;
    for (let i = 0; i < next.length; i++) {
      const ch = next[i];
      if (prev[i + off] !== ch && ch.trim()) {
        html += `<span class="ln-digit roll" style="animation-delay:${Math.min(rolled++, 8) * 24}ms">${escHtml(ch)}</span>`;
      } else {
        html += escHtml(ch);
      }
    }
    el.innerHTML = html;
    el.classList.remove('ln-up', 'ln-dn');
    if (dir) {
      void el.offsetWidth;   // restart afterglow animation
      el.classList.add(dir > 0 ? 'ln-up' : 'ln-dn');
    }
  }

  /* ── ambient background layer + scroll parallax ────────────────────────── */
  function initAmbient() {
    if (document.querySelector('.intel-ambient')) return;
    const div = document.createElement('div');
    div.className = 'intel-ambient';
    div.setAttribute('aria-hidden', 'true');
    document.body.prepend(div);
    if (REDUCE) return;
    let raf = 0;
    window.addEventListener('scroll', () => {
      if (raf) return;
      raf = requestAnimationFrame(() => {
        raf = 0;
        div.style.setProperty('--ambient-y', (window.scrollY * -0.06).toFixed(1) + 'px');
      });
    }, { passive: true });
  }

  /* ── staggered entrance reveal (panels, KPI strips, section heads) ───────
     FAIL-SAFE BY DESIGN: content is visible by default — the hidden
     pre-animation state (.intel-reveal without .in) is only applied here,
     after the IntersectionObserver is armed. A force-reveal timer then
     guarantees nothing can stay hidden even if IO callbacks never fire
     (full-page captures, instant scroll jumps, bfcache restores, etc.):
     the stagger plays for content near the fold, everything else is
     quietly revealed shortly after load. */
  function initReveal() {
    if (REDUCE || !('IntersectionObserver' in window)) return;
    const els = Array.from(document.querySelectorAll('.panel, .kpi-strip, .sec-head'));
    if (!els.length) return;
    let io = null;
    const revealAll = () => {
      els.forEach(el => el.classList.add('in'));
      if (io) { io.disconnect(); io = null; }
    };
    let batch = 0, batchReset = 0;
    try {
      io = new IntersectionObserver((entries) => {
        for (const e of entries) {
          if (!e.isIntersecting) continue;
          e.target.style.setProperty('--reveal-delay', (Math.min(batch++, 7) * 70) + 'ms');
          e.target.classList.add('in');
          if (io) io.unobserve(e.target);
        }
        cancelAnimationFrame(batchReset);
        batchReset = requestAnimationFrame(() => { batch = 0; });
      }, { rootMargin: '0px 0px -6% 0px' });
      els.forEach(el => { el.classList.add('intel-reveal'); io.observe(el); });
    } catch (e) { revealAll(); return; }
    // safety net: no element may ever be stuck hidden
    setTimeout(revealAll, 1500);
    window.addEventListener('pageshow', (e) => { if (e.persisted) revealAll(); });
  }

  /* ── market mood: breadth from /market_pulse → ambient accent tint ─────── */
  let mood = 0;
  async function initMood() {
    try {
      let row = null;
      const cached = sessionStorage.getItem('intel_mood_v1');
      if (cached) {
        const c = JSON.parse(cached);
        if (Date.now() - c.t < 10 * 60 * 1000) row = c.row;
      }
      if (!row) {
        const rows = await safeGet('market_pulse');
        row = rows && rows[0];
        if (row) sessionStorage.setItem('intel_mood_v1',
          JSON.stringify({ t: Date.now(), row: { pct_advancers: row.pct_advancers } }));
      }
      if (!row || row.pct_advancers == null) return;
      mood = Math.max(-1, Math.min(1, (row.pct_advancers - 50) / 25));
      INTEL.mood = mood;
      const rs = document.documentElement.style;
      if (Math.abs(mood) < 0.06) return;                       // neutral → keep ice
      rs.setProperty('--mood-rgb', mood > 0 ? '67,224,151' : '240,96,96');
      rs.setProperty('--mood-a', (0.03 + 0.02 * Math.abs(mood)).toFixed(3));
    } catch (e) { /* neutral fallback */ }
  }

  /* ═══ ⌘K COMMAND PALETTE ═══════════════════════════════════════════════ */

  const K_PAGES = PAGES.map((p) => ({ kind: 'page', glyph: p.glyph, tick: p.label.toUpperCase(), name: p.note, href: p.href }))
    .concat([{ kind: 'page', glyph: '✦', tick: 'ML COURSE', name: 'Machine learning on bank data: Monte Carlo, OLS, a neural network', href: 'learn-ml.html' }]);

  // the last companies opened on this browser (dossier.html calls INTEL.recent(isin))
  const RECENT = 'intel.recent.v1';
  function recent(add) {
    let a = [];
    try { a = JSON.parse(localStorage.getItem(RECENT) || '[]').filter((x) => typeof x === 'string'); } catch (e) { a = []; }
    if (add) { a = [add, ...a.filter((x) => x !== add)].slice(0, 8); try { localStorage.setItem(RECENT, JSON.stringify(a)); } catch (e) { /* private mode */ } }
    return a;
  }

  let kEl = null, kInput = null, kList = null, kItems = [], kSel = 0,
      kTickers = null, kPrevFocus = null;

  async function kLoadTickers() {
    if (kTickers) return kTickers;
    try {
      const c = sessionStorage.getItem('intel_k_tickers_v1');
      if (c) { kTickers = JSON.parse(c); return kTickers; }
    } catch (e) {}
    const rows = await safeGet('instruments?select=isin,ticker,name&order=ticker.asc&limit=1000');
    kTickers = (rows || []).filter(r => r.ticker).map(r => ({
      kind: 'ticker', glyph: '◎', tick: r.ticker, name: r.name || '', isin: r.isin,
      href: dossierHref(r.isin),
    }));
    try { sessionStorage.setItem('intel_k_tickers_v1', JSON.stringify(kTickers)); } catch (e) {}
    return kTickers;
  }

  /* fuzzy scorer: prefix ≫ word-start ≫ in-order subsequence; 0 = no match */
  function kScore(q, str) {
    str = str.toUpperCase();
    if (!q) return 1;
    const idx = str.indexOf(q);
    if (idx === 0) return 1000 - str.length;
    if (idx > 0) return (str[idx - 1] === ' ' ? 700 : 400) - idx - str.length * 0.1;
    let si = 0, score = 200, run = 0;
    for (const ch of q) {
      const found = str.indexOf(ch, si);
      if (found < 0) return 0;
      score -= (found - si) * 2;          // gap penalty
      run = found === si ? run + 1 : 0;
      score += run * 8;                   // contiguity bonus
      si = found + 1;
    }
    return Math.max(score, 1);
  }

  function kHighlight(text, q) {
    if (!q) return escHtml(text);
    const up = text.toUpperCase(), idx = up.indexOf(q);
    if (idx < 0) return escHtml(text);
    return escHtml(text.slice(0, idx)) + '<b>' + escHtml(text.slice(idx, idx + q.length)) + '</b>' +
           escHtml(text.slice(idx + q.length));
  }

  function kRender() {
    const q = kInput.value.trim().toUpperCase();
    const pool = [...K_PAGES, ...(kTickers || [])];
    let rows;
    if (!q) {
      const seen = recent().map((isin) => (kTickers || []).find((t) => t.isin === isin)).filter(Boolean).map((t) => Object.assign({}, t, { kind: 'recent' }));
      rows = [...seen.slice(0, 6), ...K_PAGES.slice(0, 12 - Math.min(6, seen.length))];
    } else {
      rows = pool
        .map(it => ({ it, s: Math.max(kScore(q, it.tick) * 1.2, kScore(q, it.name), kScore(q, it.isin || '')) }))
        .filter(r => r.s > 0)
        .sort((a, b) => b.s - a.s)
        .slice(0, 12)
        .map(r => r.it);
    }
    kItems = rows;
    kSel = 0;
    kList.innerHTML = rows.length ? rows.map((it, i) => `
      <div class="intel-k-item${i === 0 ? ' sel' : ''}" data-i="${i}" role="option" aria-selected="${i === 0}">
        <span class="ki-glyph">${it.glyph}</span>
        <span class="ki-main">
          <span class="ki-tick">${kHighlight(it.tick, q)}</span>
          <span class="ki-name">${kHighlight(it.name, q)}</span>
        </span>
        <span class="ki-kind">${it.kind}</span>
      </div>`).join('')
      : '<div class="intel-k-empty">No match — try a ticker, name or page</div>';
  }

  function kMove(d) {
    if (!kItems.length) return;
    kSel = (kSel + d + kItems.length) % kItems.length;
    kList.querySelectorAll('.intel-k-item').forEach((n, i) => {
      n.classList.toggle('sel', i === kSel);
      n.setAttribute('aria-selected', i === kSel);
      if (i === kSel) n.scrollIntoView({ block: 'nearest' });
    });
  }

  function kGo(i) {
    const it = kItems[i == null ? kSel : i];
    if (it) { closePalette(); location.href = it.href; }
  }

  function buildPalette() {
    kEl = document.createElement('div');
    kEl.className = 'intel-k';
    kEl.setAttribute('role', 'dialog');
    kEl.setAttribute('aria-label', 'Command palette');
    const isMac = /Mac/i.test(navigator.platform || '');
    kEl.innerHTML = `
      <div class="intel-k-box">
        <div class="intel-k-inputrow">
          <span class="glyph">⌕</span>
          <input class="intel-k-input" type="text" spellcheck="false" autocomplete="off"
                 placeholder="Ticker, company or page …" aria-label="Search">
          <span class="ki-kind" style="font-family:var(--mono);font-size:9px;color:var(--text4);letter-spacing:.12em">${isMac ? '⌘K' : 'CTRL K'}</span>
        </div>
        <div class="intel-k-list" role="listbox"></div>
        <div class="intel-k-hints">
          <span><kbd>↑↓</kbd>navigate</span><span><kbd>↵</kbd>open</span><span><kbd>esc</kbd>close</span>
        </div>
      </div>`;
    kInput = kEl.querySelector('.intel-k-input');
    kList  = kEl.querySelector('.intel-k-list');
    kInput.addEventListener('input', kRender);
    kInput.addEventListener('keydown', (e) => {
      if (e.key === 'ArrowDown' || (e.key === 'Tab' && !e.shiftKey)) { e.preventDefault(); kMove(1); }
      else if (e.key === 'ArrowUp' || (e.key === 'Tab' && e.shiftKey)) { e.preventDefault(); kMove(-1); }
      else if (e.key === 'Enter')  { e.preventDefault(); kGo(); }
      else if (e.key === 'Escape') { e.preventDefault(); closePalette(); }
      e.stopPropagation();
    });
    kList.addEventListener('click', (e) => {
      const n = e.target.closest('.intel-k-item');
      if (n) kGo(+n.dataset.i);
    });
    kList.addEventListener('mousemove', (e) => {
      const n = e.target.closest('.intel-k-item');
      if (n && +n.dataset.i !== kSel) { kSel = +n.dataset.i; kMove(0); }
    });
    kEl.addEventListener('mousedown', (e) => { if (e.target === kEl) closePalette(); });
    document.body.appendChild(kEl);
  }

  function openPalette() {
    if (kEl) { kEl.style.display = 'flex'; }
    else buildPalette();
    kPrevFocus = document.activeElement;
    kInput.value = '';
    kRender();
    kLoadTickers().then(() => { if (kEl.style.display !== 'none') kRender(); });
    kInput.focus();
  }
  function closePalette() {
    if (!kEl) return;
    kEl.style.display = 'none';
    if (kPrevFocus && kPrevFocus.focus) { try { kPrevFocus.focus(); } catch (e) {} }
  }
  const paletteOpen = () => kEl && kEl.style.display !== 'none';

  document.addEventListener('keydown', (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      paletteOpen() ? closePalette() : openPalette();
      return;
    }
    if (!paletteOpen()) {
      if (e.key === '/' && !e.metaKey && !e.ctrlKey && !e.altKey) {
        const t = e.target;
        const typing = t && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA' ||
                             t.tagName === 'SELECT' || t.isContentEditable);
        if (!typing) { e.preventDefault(); openPalette(); }
      }
      return;
    }
    if (e.key === 'Escape') { e.preventDefault(); closePalette(); }
    else if (e.key === 'Tab') { e.preventDefault(); kInput.focus(); }   // keyboard trap
  });

  /* ── site nav ── */
  /* The nav: the pages used most as links, everything else one click away in the All pages panel (2026-12-27; it had grown to
     thirteen links and wrapped onto a second line). The page you are on is always in the row. The panel hangs on <body>:
     the topbars have a backdrop-filter, which would trap a fixed child inside them. */
  let panel = null, panelBtn = null;
  const isMac = /Mac|iP(hone|ad|od)/i.test(navigator.platform || '');
  const herePage = () => {
    const f = location.pathname.split('/').pop() || 'index.html';
    return f.startsWith('learn-') ? 'learn.html' : f;
  };
  function buildPanel() {
    const here = herePage();
    panel = document.createElement('div');
    panel.className = 'sn-panel'; panel.id = 'snPanel'; panel.hidden = true;
    panel.innerHTML = `<div class="sn-sheet" role="dialog" aria-label="All pages">
      <div class="sn-cols">${[...new Set(PAGES.map((p) => p.group))].map((g) => `<section><h3>${g}</h3>
        ${PAGES.filter((p) => p.group === g).map((p) => `<a class="sn-card${p.href === here ? ' active' : ''}" href="${p.href}"${p.href === here ? ' aria-current="page"' : ''}>
          <i aria-hidden="true">${p.glyph}</i><b>${p.label}</b><span>${p.note}</span></a>`).join('')}</section>`).join('')}</div>
      <div class="sn-foot"><button type="button" class="sn-find">⌕ Find a company or page <kbd>${isMac ? '⌘K' : 'Ctrl K'}</kbd></button>
        <button type="button" class="sn-density" aria-pressed="${density === 'compact'}" title="Toggle reading density (compact ⇄ comfort)">${density === 'compact' ? 'COMPACT' : 'COMFORT'}</button>
        <button type="button" class="sn-close">Close</button></div></div>`;
    document.body.appendChild(panel);
    panel.querySelector('.sn-find').addEventListener('click', () => { closePanel(); openPalette(); });
    panel.querySelector('.sn-density').addEventListener('click', toggleDensity);
    panel.querySelector('.sn-close').addEventListener('click', () => closePanel(true));
    panel.addEventListener('mousedown', (e) => { if (e.target === panel) closePanel(); });
    panel.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') { e.preventDefault(); closePanel(true); return; }
      if (e.key !== 'Tab') return;                              // keep the keyboard inside while it is open
      const f = [...panel.querySelectorAll('a, button')], a = document.activeElement;
      if (e.shiftKey && a === f[0]) { e.preventDefault(); f[f.length - 1].focus(); }
      else if (!e.shiftKey && a === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
    });
  }
  function openPanel(btn, viaKeyboard) {
    if (!panel) buildPanel();
    panelBtn = btn;
    const r = btn.getBoundingClientRect();
    panel.style.setProperty('--sn-top', Math.max(8, Math.min(r.bottom + 10, innerHeight - 220)) + 'px');
    panel.hidden = false; btn.setAttribute('aria-expanded', 'true');
    if (viaKeyboard) panel.querySelector('a').focus();
  }
  function closePanel(refocus) {
    if (!panel || panel.hidden) return;
    panel.hidden = true;
    if (panelBtn) { panelBtn.setAttribute('aria-expanded', 'false'); if (refocus) panelBtn.focus(); }
  }
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && panel && !panel.hidden) closePanel(true); });

  function injectNav() {
    const mount = document.querySelector('[data-intel-nav]');
    if (!mount) return;
    const here = herePage();
    const nav = document.createElement('nav');
    nav.className = 'site-nav';
    nav.setAttribute('aria-label', 'Site');
    nav.innerHTML = PAGES.filter((p) => p.top || p.href === here).map((p) =>
      `<a class="sn-link${p.href === here ? ' active' : ''}" href="${p.href}"${p.href === here ? ' aria-current="page"' : ''}>${p.label}</a>`).join('') +
      `<button type="button" class="sn-all" aria-haspopup="dialog" aria-expanded="false" aria-controls="snPanel"><i aria-hidden="true"></i>All pages</button>` +
      `<button type="button" class="sn-klaunch" title="Find a company or page">${isMac ? '⌘K' : 'CTRL K'}</button>`;
    const all = nav.querySelector('.sn-all');
    all.addEventListener('click', (e) => { if (panel && !panel.hidden) closePanel(); else openPanel(all, e.detail === 0); });
    nav.querySelector('.sn-klaunch').addEventListener('click', openPalette);
    mount.replaceChildren(nav);
  }

  function initMotion() {
    injectNav();
    initAmbient();
    initReveal();
    initMood();
  }
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initMotion);
  } else {
    initMotion();
  }

  /* ═══ FUNDAMENTALS: analyst consensus + balance-sheet health ═══════════
     Shared so portfolio, radar and dossier all read the yfinance
     fundamentals (api.analyst_consensus / api.financials_key) the same way
     and render identical chips. Scoring mirrors the company dossier. */

  const REC_LABEL = { strong_buy: 'STR BUY', buy: 'BUY', hold: 'HOLD',
                      sell: 'SELL', strong_sell: 'STR SELL' };
  function recColor(key) {
    if (key === 'strong_buy' || key === 'buy') return '#43e097';
    if (key === 'hold') return '#f5a623';
    if (key === 'sell' || key === 'strong_sell') return '#f06060';
    return '#5a6377';
  }
  // From an api.analyst_consensus row + current price. Upside assumes price
  // and targets share a currency (Oslo names quote in NOK, as do the targets).
  function analystRead(c, price) {
    if (!c) return null;
    const tm = c.target_mean == null ? null : +c.target_mean;
    const p  = price == null ? null : +price;
    return {
      recKey: c.rec_key || null,
      recMean: c.rec_mean == null ? null : +c.rec_mean,
      label: REC_LABEL[c.rec_key] || (c.rec_key ? String(c.rec_key).toUpperCase() : '—'),
      color: recColor(c.rec_key),
      n: c.num_analysts == null ? null : +c.num_analysts,
      targetMean: tm,
      targetHigh: c.target_high == null ? null : +c.target_high,
      targetLow:  c.target_low  == null ? null : +c.target_low,
      ccy: c.quote_ccy || '',
      upside: (tm != null && p && p > 0) ? (tm / p - 1) * 100 : null,
    };
  }

  const _clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  function healthBand(s) {
    if (s == null)  return { c: '#5a6377', t: 'n/a' };
    if (s >= 80)    return { c: '#43e097', t: 'robust' };
    if (s >= 65)    return { c: '#7ed99f', t: 'solid' };
    if (s >= 50)    return { c: '#f5a623', t: 'adequate' };
    if (s >= 35)    return { c: '#f0883e', t: 'stretched' };
    return { c: '#f06060', t: 'fragile' };
  }
  // Composite 0–100 from leverage/liquidity/solvency/interest-coverage on a
  // single latest-annual api.financials_key row. null pillars (banks/insurers
  // with no net-debt / working-capital concept) drop out of the weighting.
  function finHealth(row) {
    if (!row) return null;
    const n = (v) => v == null ? null : +v;
    const nd = n(row.net_debt), eb = n(row.ebitda);
    const ca = n(row.current_assets), cl = n(row.current_liabilities);
    const eq = n(row.equity), ta = n(row.total_assets);
    const ebit = n(row.ebit), ie = n(row.interest_expense);
    const sLev = (nd == null || eb == null || eb <= 0) ? null
      : nd <= 0 ? 100 : _clamp(95 - (nd / eb) * 20, 5, 95);
    const sLiq = (ca == null || cl == null || cl <= 0) ? null
      : _clamp(25 + (ca / cl - 0.5) * 50, 5, 100);
    const sSol = (eq == null || ta == null || ta <= 0) ? null
      : _clamp((eq / ta) * 160, 5, 100);
    let sCov;
    if (ebit == null) sCov = null;
    else { const i = ie == null ? 0 : Math.abs(ie);
      sCov = i < 1 ? (ebit > 0 ? 100 : 40) : (ebit / i <= 0 ? 5 : _clamp((ebit / i) * 9, 5, 100)); }
    const W = { lev: 0.30, sol: 0.25, cov: 0.25, liq: 0.20 };
    let acc = 0, wsum = 0;
    [[sLev, W.lev], [sSol, W.sol], [sCov, W.cov], [sLiq, W.liq]].forEach(([s, w]) => {
      if (s != null) { acc += s * w; wsum += w; }
    });
    const score = wsum ? Math.round(acc / wsum) : null;
    const div = n(row.dividends_paid), fcf = n(row.fcf);
    return {
      score, band: healthBand(score),
      pillars: { lev: sLev, liq: sLiq, sol: sSol, cov: sCov },
      ndE: (nd != null && eb && eb > 0) ? nd / eb : null,
      netCash: nd != null && nd <= 0,
      fcf, dividends: div,
      fcfCover: (fcf != null && div != null && Math.abs(div) > 0) ? fcf / Math.abs(div) : null,
      period: row.period_end, ccy: row.report_ccy || '',
    };
  }

  // Self-contained pill (inline styles → no per-page CSS needed).
  function _pill(color, text, title) {
    const t = title ? ` title="${escHtml(title)}"` : '';
    return `<span class="intel-pill"${t} style="display:inline-flex;align-items:center;gap:4px;`
      + `font:600 9.5px/1 'IBM Plex Mono',monospace;letter-spacing:.04em;padding:3px 6px;`
      + `border-radius:4px;border:1px solid ${color}55;color:${color};background:${color}14;`
      + `white-space:nowrap">${escHtml(text)}</span>`;
  }

  function analystChip(consensus, price) {
    const a = analystRead(consensus, price);
    if (!a || (!a.recKey && a.upside == null)) return '';
    const ups = a.upside == null ? '' : ` ${a.upside >= 0 ? '+' : '−'}${Math.abs(a.upside).toFixed(0)}%`;
    const title = [
      a.n != null ? `${a.n} analysts` : '',
      a.recMean != null ? `mean rec ${a.recMean.toFixed(2)}/5` : '',
      a.targetMean != null ? `target ${fmtNum(a.targetMean, 2)} ${a.ccy}` : '',
      (a.targetLow != null && a.targetHigh != null) ? `range ${fmtNum(a.targetLow, 0)}–${fmtNum(a.targetHigh, 0)}` : '',
    ].filter(Boolean).join(' · ');
    return _pill(a.color, '◈ ' + a.label + ups, title);
  }

  function healthChip(finRow) {
    const h = finHealth(finRow);
    if (!h || h.score == null) return '';
    const lev = h.netCash ? 'net cash' : (h.ndE != null ? fmtNum(h.ndE, 1) + '× ND/EBITDA' : '');
    const fcf = h.fcfCover != null ? `FCF÷div ${fmtNum(h.fcfCover, 1)}×` : '';
    const title = [`health ${h.score}/100 · ${h.band.t}`, lev, fcf,
                   `FY ${String(h.period).slice(0, 4)}`].filter(Boolean).join(' · ');
    return _pill(h.band.c, '❤ ' + h.score, title);
  }

  function leverageChip(finRow) {
    const h = finHealth(finRow);
    if (!h || (h.ndE == null && !h.netCash)) return '';
    const txt = h.netCash ? 'net cash' : fmtNum(h.ndE, 1) + '× lev';
    const col = healthBand(h.pillars.lev).c;
    return _pill(col, '⚖ ' + txt, h.netCash ? 'Net cash — no net debt'
      : `Net debt / EBITDA ${fmtNum(h.ndE, 2)}× · lower = safer · FY ${String(h.period).slice(0, 4)}`);
  }

  function fcfChip(finRow) {
    const h = finHealth(finRow);
    if (!h || h.fcf == null) return '';
    if (h.fcfCover != null) {
      const col = h.fcfCover >= 1 ? '#43e097' : h.fcfCover >= 0.5 ? '#f5a623' : '#f06060';
      return _pill(col, '⊳ FCF ' + fmtNum(h.fcfCover, 1) + '×',
        `Free cash flow covers ${fmtNum(h.fcfCover, 2)}× of dividends paid · >1× = self-funded · FY ${String(h.period).slice(0, 4)}`);
    }
    const col = h.fcf >= 0 ? '#7ed99f' : '#f06060';
    return _pill(col, '⊳ FCF ' + (h.fcf >= 0 ? '+' : '−') + fmtCompact(Math.abs(h.fcf)),
      `Free cash flow ${fmtCompact(h.fcf)} ${h.ccy} · no dividend paid · FY ${String(h.period).slice(0, 4)}`);
  }

  // Conviction score breakdown — why a conviction number. Mirrors ENEXT
  // conviction_alerts.py's conviction_breakdown() exactly (labels, order,
  // allocation) so the page and the email never disagree. Returns
  // [label, points] pairs; works on live api.conviction rows and on
  // api.conviction_snapshot / conviction_entries rows of either model.
  //  v4 (model 'v4', ENEXT sql/conviction_v4.sql): the score is a bounded
  //   function of agreeing evidence, not a sum — the conviction the evidence
  //   would give without conflicts is allocated across the families pointing
  //   the flagged way, and conflicting evidence shows as the points it cost,
  //   so the bars always sum to the score.
  //  v3 rows (before 2026-09-29): the itemized pts_* components.
  function convictionBreakdown(row) {
    const n = v => v == null ? 0 : Number(v);
    if (row.model === 'v4') {
      const sgn = row.side === 'LONG' ? 1 : -1;
      const fam = [
        [n(row.ev_dark), `Dark flow: ${sgn > 0 ? n(row.dark_buy_days) : n(row.dark_sell_days)} ${sgn > 0 ? 'buy' : 'sell'}-impact day(s)`],
        [n(row.ev_insider), `${n(row.insider_buyers_14d)} insider buyer(s), 14d`],
        [n(row.ev_short), `Short interest ${n(row.short_pct).toFixed(2)}% (${n(row.short_pct_change) >= 0 ? '+' : ''}${n(row.short_pct_change).toFixed(2)} pp, 2 weeks)`],
      ];
      const aligned = fam.filter(([v]) => v * sgn > 0).map(([v, l]) => [l, Math.abs(v)]);
      const opposed = fam.filter(([v]) => v * sgn < 0).reduce((a, [v]) => a + Math.abs(v), 0);
      const tot = aligned.reduce((a, [, v]) => a + v, 0);
      if (!tot) return [];
      const breadth = 1 + 0.25 * Math.max(aligned.length - 1, 0);
      const noConflict = Math.round(100 * (1 - Math.exp(-tot * breadth / 2.5)));
      const parts = aligned.map(([l, v]) => [l, Math.round(noConflict * v / tot)]);
      const cost = noConflict - n(row.conviction);
      if (opposed && cost > 0) parts.push(['Conflicting evidence', -cost]);
      return parts;
    }
    const dir = row.side === 'LONG' ? 1 : -1;
    const parts = [];
    if (n(row.pts_direction_strength))
      parts.push(['Signal direction & strength', n(row.pts_direction_strength)]);
    if (n(row.pts_days_confirmed))
      parts.push([`${row.direction_days} day(s) of signals confirmed`, n(row.pts_days_confirmed)]);
    if (n(row.pts_event_proximity))
      parts.push([`${row.next_event_type || 'Event'} in ${row.days_to_event}d`, n(row.pts_event_proximity)]);
    if (n(row.pts_short_interest_level))
      parts.push([dir > 0 ? 'High short interest + dark accumulation' : 'Elevated short interest',
                  n(row.pts_short_interest_level)]);
    if (n(row.pts_dark_confirmation))
      parts.push([`Dark flow confirmed ${row.confirmed_days}d`, n(row.pts_dark_confirmation)]);
    if (n(row.pts_insider_buying))
      parts.push([`${row.insider_buyers_14d} insider(s) buying`, n(row.pts_insider_buying)]);
    if (n(row.pts_insider_selling))
      parts.push([n(row.pts_insider_selling) < 0 ? 'Insiders selling, no buyers' : 'Net insider selling supports short',
                  n(row.pts_insider_selling)]);
    if (n(row.pts_short_interest_change))
      parts.push([dir > 0 ? 'Short interest covering' : 'Short interest building',
                  n(row.pts_short_interest_change)]);
    return parts;
  }

  // World Intel data health — one rule for every page (world.html, index.html).
  // A job is LATE once it has missed about two cycles (3 × cadence + 10 min);
  // its data is STALE past the source's stale_after_min; failing is FAILING.
  // Before 2026-09-29 only staleness was checked, and Yahoo's stale window is
  // 26 h — a 15-minute job could stop for hours and still read green.
  function sourceHealth(x, now = Date.now()) {
    const cadMs = (x.cadence_min || 60) * 6e4, staleMs = (x.stale_after_min || 1440) * 6e4;
    const since = x.last_success ? now - new Date(x.last_success).getTime() : Infinity;
    const age = m => m >= 1440 ? Math.round(m / 1440) + ' d' : m >= 90 ? Math.round(m / 60) + ' h' : Math.round(m) + ' min';
    if (x.last_status === 'error' && (x.consecutive_failures || 0) >= 1)
      return since < staleMs ? { state: 'warn', why: `failing ×${x.consecutive_failures} — serving data from ${age(since / 6e4)} ago` }
                             : { state: 'bad', why: `failing ×${x.consecutive_failures}, data stale` };
    if (!x.last_success) return { state: 'bad', why: 'never succeeded' };
    if (since > staleMs) return { state: 'bad', why: `stale — last success ${age(since / 6e4)} ago` };
    if (since > 3 * cadMs + 10 * 6e4) return { state: 'warn', why: `late — last success ${age(since / 6e4)} ago, runs every ${age(cadMs / 6e4)}` };
    if (x.last_status === 'partial') return { state: 'warn', why: 'partial run' };
    return { state: 'ok', why: '' };
  }
  // The scheduler itself (launchd, every 15 min): stalled once the newest run is 45 min old.
  function pipelineHealth(lastRunTs, now = Date.now()) {
    if (!lastRunTs) return { state: 'bad', ageMin: null };
    const ageMin = (now - new Date(lastRunTs).getTime()) / 6e4;
    return { state: ageMin > 45 ? 'bad' : ageMin > 25 ? 'warn' : 'ok', ageMin };
  }

  // Catalyst radar breakdown — the itemized component scores behind
  // api.catalyst_radar's single catalyst_score (ENEXT sql/catalyst_radar.sql,
  // the s_* columns × their fixed weights: insider .25, dark .20, signal
  // .15, whale .15, volume .10, trend .10, short .05). Zero-value
  // components are omitted; [label, points] pairs, heaviest weight first.
  function catalystBreakdown(row) {
    const n = v => v == null ? 0 : Number(v);
    const pts = (s, w) => Math.round(n(s) * w * 100);
    const parts = [];
    const pInsider = pts(row.s_insider, 0.25);
    if (pInsider) {
      const v = n(row.insider_net_value_30d);
      parts.push([`Insiders net ${v >= 0 ? 'buying' : 'selling'} — NOK ${fmtCompact(Math.abs(v))}, 30d`, pInsider]);
    }
    const pDark = pts(row.s_dark, 0.20);
    if (pDark) {
      parts.push([`Dark flow ${n(row.dark_pct_vs_5d_norm).toFixed(1)}pp above its 5d norm${row.dark_side_bias ? ' · ' + row.dark_side_bias + ' bias' : ''}`, pDark]);
    }
    const pSignal = pts(row.s_signal, 0.15);
    if (pSignal) {
      parts.push([`${row.sig_count_14d || 0} smart signal(s) fired, 14d${row.sig_hit_rate_t5 != null ? ' · ' + n(row.sig_hit_rate_t5).toFixed(0) + '% hist. hit-rate' : ''}`, pSignal]);
    }
    const pWhale = pts(row.s_whale, 0.15);
    if (pWhale) {
      parts.push([`${row.whale_14d || 0} whale print(s), 14d${row.whale_notional_14d ? ' · NOK ' + fmtCompact(n(row.whale_notional_14d)) : ''}`, pWhale]);
    }
    const pVolume = pts(row.s_volume, 0.10);
    if (pVolume) {
      parts.push([`Volume ${n(row.adv_zscore).toFixed(1)}σ above average`, pVolume]);
    }
    const pTrend = pts(row.s_trend, 0.10);
    if (pTrend) {
      const v = n(row.excess_ret_10s_pct);
      parts.push([`Price ${v >= 0 ? '+' : ''}${v.toFixed(1)}% vs market, ~14d`, pTrend]);
    }
    const pShort = pts(row.s_short, 0.05);
    if (pShort) {
      const v = n(row.short_pct_chg);
      parts.push([`Short interest ${v >= 0 ? 'building' : 'covering'} ${Math.abs(v).toFixed(2)}pp`, pShort]);
    }
    return parts;
  }

  // injectNav is exposed so pages that render their shell via JS (fastrente)
  // can re-run nav injection after the [data-intel-nav] mount appears.
  // What a move in one driver does to a year's EPS in a company model (api.model_latest): s = a fraction of its price, or points for a
  // rate. Each quarter carries its own level: today's, or the model's path for tankers and for a season (as levelIn in dossier-model.js).
  function driverEps(m, d, fy, s) {
    const ok = (v) => v != null && isFinite(+v), slope = +((m.below || {}).eps_per_mnok) || 0, pp = d.unit === '%', tk = (m.meta || {}).template === 'tankers'; let e = 0;
    for (const p of ['Q1', 'Q2', 'Q3', 'Q4']) { const l = `${p} ${fy}`, k = (d.known || {})[l], path = (d.path || {})[l]; if (k == null) continue; e += s * (pp ? 1 : ok(path) && (tk || +k < 0.05) ? +path : +d.latest || 0) * (1 - +k) * (+d.sens || 0); }
    return e * slope;
  }

  window.INTEL = { API, PAGES, driverEps, safeGet, once, overview, niceName, recent, fmtNum, fmtPct, fmtNOK, fmtCompact, dossierHref, selskapHref,
                   tkLink, chartDefaults, injectNav, liveNumber, openPalette,
                   toggleDensity, mood,
                   analystRead, finHealth, healthBand,
                   analystChip, healthChip, leverageChip, fcfChip,
                   convictionBreakdown, catalystBreakdown, sourceHealth, pipelineHealth };
})();

// ── traffic: one cookieless count per page view, and the seconds the page was visible (slensvik.com/traffic.html;
//    ENEXT sql/traffic.sql). Nothing is kept in the browser except an opt-out: ?notrack=1 (undo with ?notrack=0). ──
(() => {
  try {
    if (!/(^|\.)slensvik\.com$/.test(location.hostname) || navigator.webdriver) return;
    if (document.documentElement.hasAttribute('data-nocount')) return;       // 404.html: a mistyped address is not a page
    try {
      if (/[?&]notrack=1\b/.test(location.search)) localStorage.setItem('slensvik.notrack', '1');
      if (/[?&]notrack=0\b/.test(location.search)) localStorage.removeItem('slensvik.notrack');
      if (localStorage.getItem('slensvik.notrack') === '1') return;
    } catch (e) { /* storage blocked: count as usual */ }
    const HIT = 'https://api.slensvik.com/rpc/hit', p = location.pathname;
    let ref = '';
    try { const r = document.referrer ? new URL(document.referrer) : null; if (r && r.hostname !== location.hostname) ref = r.hostname; } catch (e) { /* no referrer */ }
    // text/plain keeps it a CORS "simple" request: no preflight, and keepalive survives the page closing
    const send = (o, keep) => { try { fetch(HIT, { method: 'POST', body: JSON.stringify(o), headers: { 'Content-Type': 'text/plain' }, keepalive: !!keep, credentials: 'omit' }).catch(() => {}); } catch (e) { /* ignore */ } };
    const view = () => setTimeout(() => send({ p, r: ref, w: Math.round(screen.width || innerWidth), k: 'view' }), 300);
    if (document.readyState === 'complete') view(); else addEventListener('load', view, { once: true });
    // visible time, reported each time the page is hidden (tab switch, close) as the seconds since the last report
    let since = document.visibilityState === 'visible' ? Date.now() : 0, acc = 0;
    const flush = () => {
      if (since) { acc += Date.now() - since; since = 0; }
      const s = Math.round(acc / 1000);
      if (s >= 2) { send({ p, k: 'time', s }, true); acc = 0; }
    };
    document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'hidden') flush(); else since = Date.now(); });
    addEventListener('pagehide', flush);
  } catch (e) { /* counting must never break a page */ }
})();
