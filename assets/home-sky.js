/* home-sky.js — the front page's hero (2026-12-27): Oslo Børs as a sky. Every listed company is a body, its area by market value,
   and the sky rearranges itself by question:
     today     the last session's move, a swarm around zero
     year      this year's return (a log scale: −50 % sits as far from zero as +100 %)
     sector    clusters by sector, coloured by the last session
     reports   days to the next report, coloured by our forecast of it: green likely to beat the analysts, red to miss, grey a coin toss
     priced    the growth in earnings the price assumes for ten years (DossierAssume.growthIn, the dossier's own arithmetic)
   Under it, one sentence computed from the same rows. Hover names a body, a click opens its dossier; on a phone the first tap
   names it and the second opens it. Plain 2D canvas, sprites per colour, paused off screen and in a hidden tab; still under
   prefers-reduced-motion. Replaces the three.js constellation, whose positions meant nothing.

   HomeSky.wait(els) draws the sky as dust while the table is on its way (the same dust the companies then grow out of) and
   already takes a click on an arrangement; HomeSky.start(els, rows, extra) puts the companies in it.
   els = { canvas, tip, say, chips }   rows = api.stock_overview · extra = { osebxYtd, read: Map isin → reading } */
(function () {
  'use strict';
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1) => !fin(v) ? '—' : (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const med = (xs) => { const a = xs.filter(fin).map(Number).sort((x, y) => x - y), n = a.length; return !n ? null : n % 2 ? a[(n - 1) / 2] : (a[n / 2 - 1] + a[n / 2]) / 2; };
  const REDUCE = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const nice = (r) => window.INTEL.niceName(r.name, r.ticker);
  const day = (s, o) => new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', Object.assign({ timeZone: 'UTC' }, o));

  const UP = [67, 224, 151], DN = [240, 96, 96], MIDC = [112, 124, 148], ICE = [79, 195, 247], AMB = [245, 166, 35];
  const mix = (a, b, t) => a.map((v, i) => Math.round(v + (b[i] - v) * t));
  const ret = (v, full) => !fin(v) ? MIDC : mix(MIDC, v >= 0 ? UP : DN, Math.pow(clamp(Math.abs(v) / full, 0, 1), 0.7));

  // the radar's window: 35 days counted from the last session, not from today
  const soon = (n) => !!n.r.next_report && (Date.parse(n.r.next_report) - Date.parse(S.last)) / 864e5 <= 35;
  // from New Year to the first close, "this year" is still last year's: then it is named
  const past = () => { const y = String(S.last || '').slice(0, 4); return y && y !== String(new Date().getFullYear()) ? y : ''; };
  const VIEWS = {
    today: { label: 'The last session', val: (n) => n.r.r1d, unit: '%', x: (v) => Math.sign(v) * Math.sqrt(clamp(Math.abs(v), 0, 9) / 9), ticks: [-9, -4, -1, 0, 1, 4, 9], tf: (t) => `${sg(t, 0)} %`, col: (n) => ret(n.r.r1d, 4) },
    year: { get label() { return past() ? `In ${past()}` : 'This year'; }, val: (n) => n.r.rytd, unit: '%', x: (v) => clamp(Math.log(1 + clamp(v, -90, 900) / 100) / Math.log(3), -1, 1), ticks: [-67, -50, -25, 0, 33, 100, 200], tf: (t) => `${sg(t, 0)} %`, col: (n) => ret(n.r.rytd, 60) },
    sector: { label: 'By sector', val: (n) => n.r.r1d, unit: '%', cluster: true, col: (n) => ret(n.r.r1d, 4) },
    reports: { label: 'Next reports', val: (n) => n.r.days_to_report, unit: 'days', x: (v) => clamp(v, 0, 70) / 35 - 1, ticks: [0, 14, 28, 42, 56, 70], tf: null, col: (n) => n.code === 'good' ? UP : n.code === 'weak' ? DN : n.code === 'even' ? [164, 173, 191] : mix(MIDC, [30, 38, 54], 0.45) },
    priced: { label: 'What prices assume', val: (n) => n.grow, unit: '% a year', x: (v) => clamp(v / 25, -1, 1), ticks: [-20, -10, 0, 10, 20], tf: (t) => t === 0 ? 'stand still' : `${sg(t, 0)} % a year`, col: (n) => !fin(n.grow) ? MIDC : mix(MIDC, n.grow >= 0 ? ICE : AMB, Math.pow(clamp(Math.abs(n.grow) / 14, 0, 1), 0.7)) },
  };

  // Yahoo's sector names in plain words (on Oslo Børs "Consumer Defensive" is mostly salmon)
  const PLAIN = { 'Consumer Defensive': 'Food', 'Consumer Cyclical': 'Retail', 'Communication Services': 'Telecom, media', 'Financial Services': 'Finance', 'Basic Materials': 'Materials', 'Real Estate': 'Property' };
  const S = { N: [], view: null, W: 0, H: 0, dpr: 1, hover: null, t0: 0, dur: 0, marks: [], sprites: new Map(), raf: 0, on: true };
  let cv, cx, tip, sayEl, extra = {};

  /* ── sprites: a lit sphere with a halo, one per colour ── */
  function sprite(c) {
    const k = c.map((v) => Math.round(v / 8) * 8).join(',');
    let s = S.sprites.get(k); if (s) return s;
    s = document.createElement('canvas'); s.width = s.height = 160;
    const g = s.getContext('2d'), C = k;
    let r = g.createRadialGradient(80, 80, 30, 80, 80, 80); r.addColorStop(0, `rgba(${C},.34)`); r.addColorStop(1, `rgba(${C},0)`); g.fillStyle = r; g.fillRect(0, 0, 160, 160);
    r = g.createRadialGradient(64, 60, 4, 80, 80, 50); const hi = c.map((v) => Math.round(v + (255 - v) * 0.5)), lo = c.map((v) => Math.round(v * 0.42));
    r.addColorStop(0, `rgb(${hi})`); r.addColorStop(0.42, `rgb(${C})`); r.addColorStop(1, `rgb(${lo})`);
    g.fillStyle = r; g.beginPath(); g.arc(80, 80, 48, 0, 7); g.fill();
    S.sprites.set(k, s); return s;
  }

  /* ── layouts ── */
  function radii(k) { const top = Math.max(...S.N.map((n) => n.m)), max = clamp(S.W * 0.034, 15, 40) * k; for (const n of S.N) n.R = Math.max(1.9 * Math.sqrt(k), max * Math.pow(n.m / top, 0.40)); }
  // each body as near the axis as it can get without touching one already placed: exact, largest first
  function swarm(list, X) {
    const P = []; let ext = 0;
    for (const n of list) {
      const x = X(n), bad = [];
      for (const p of P) { const g = p.R + n.R + 1.6, dx = Math.abs(p.x - x); if (dx < g) { const h = Math.sqrt(g * g - dx * dx); bad.push([p.y - h, p.y + h]); } }
      let y = 0;
      if (bad.some((b) => b[0] < 0 && b[1] > 0)) { const c = bad.flat().filter((v) => !bad.some((b) => v > b[0] + 1e-6 && v < b[1] - 1e-6)); y = c.reduce((a, b) => Math.abs(b) < Math.abs(a) ? b : a, Infinity); }
      P.push({ x, y, R: n.R, n }); ext = Math.max(ext, Math.abs(y) + n.R);
    }
    return { P, ext };
  }
  function layout(name) {
    const V = VIEWS[name], W = S.W, H = S.H, small = W < 620, padX = small ? 16 : 54, axisH = 34;
    const out = [], inn = S.N.filter((n) => V.cluster ? true : fin(V.val(n)));
    S.marks = [];
    if (V.cluster) {
      const by = new Map(); for (const n of S.N) { const s = PLAIN[n.r.sector] || n.r.sector || 'Other'; if (!by.has(s)) by.set(s, []); by.get(s).push(n); }
      const G = [...by].map(([s, a]) => ({ s, a, m: a.reduce((t, n) => t + n.m, 0) })).filter((g) => g.a.length >= 4).sort((a, b) => b.m - a.m);
      for (let k = 1, tries = 0; tries < 7; tries++, k *= 0.88) {
        radii(k);
        for (const g of G) {                                              // pack each sector round its largest company
          const P = []; let r = 0;
          for (const n of g.a) { let x = 0, y = 0; if (P.length) { let a = P.length * 2.4, d = n.R; for (let i = 0; i < 1400; i++) { x = Math.cos(a) * d; y = Math.sin(a) * d * 0.92; if (!P.some((p) => (p.x - x) ** 2 + (p.y - y) ** 2 < (p.R + n.R + 1.4) ** 2)) break; a += 0.36; d += 0.32; } } P.push({ x, y, R: n.R, n }); r = Math.max(r, Math.hypot(x, y) + n.R); }
          g.P = P; g.r = r;
        }
        const rowsN = small ? 4 : 2, rows = Array.from({ length: rowsN }, () => []), w = rows.map(() => 0);
        for (const g of G) g.w = Math.max(2 * g.r, g.s.length * (small ? 6.2 : 6.8));      // a small cluster is as wide as its name
        for (const g of G) { const i = w.indexOf(Math.min(...w)); rows[i].push(g); w[i] += g.w + 26; }
        const need = rows.reduce((t, r) => t + Math.max(...r.map((g) => 2 * g.r), 0) + 30, 0);
        if ((Math.max(...w) <= W - 2 * padX + 26 && need <= H - 6) || tries === 6) {
          let y = (H - need) / 2;
          rows.forEach((r, i) => { const h = Math.max(...r.map((g) => 2 * g.r)); let x = (W - w[i] + 26) / 2; y += 24;
            for (const g of r) { const gx = x + g.w / 2, gy = y + h / 2; for (const p of g.P) out.push([p.n, gx + p.x, gy + p.y]); S.marks.push({ x: gx, y: gy - g.r - 9, t: g.s, v: med(g.a.map((n) => n.r.r1d)) }); x += g.w + 26; } y += h + 6; });
          break;
        }
      }
    } else {
      const X = (n) => W / 2 + V.x(V.val(n)) * (W / 2 - padX - 6), mid = (H - axisH) / 2;
      let r; for (let k = 1, tries = 0; tries < 9; tries++, k *= 0.9) { radii(k); r = swarm(inn, X); if (r.ext <= mid - 4) break; }
      for (const p of r.P) out.push([p.n, p.x, mid + p.y]);
      for (const t of V.ticks) S.marks.push({ x: W / 2 + V.x(t) * (W / 2 - padX - 6), y: H - 10, t: name === 'reports' ? (t === 0 ? 'today' : day(new Date(Date.now() + t * 864e5).toISOString(), { day: 'numeric', month: 'short' })) : V.tf(t), axis: true, zero: t === 0 });
    }
    const placed = new Set(out.map((o) => o[0]));
    for (const n of S.N) { n.sx = n.x; n.sy = n.y; n.sr = n.dr; n.sc = n.c; n.sa = n.a; }
    for (const [n, x, y] of out) { n.tx = x; n.ty = y; n.ta = 1; n.tr = n.R; n.tc = V.col(n); }
    for (const n of S.N) if (!placed.has(n)) { n.ta = 0; n.tx = n.x; n.ty = n.y; n.tr = n.dr || n.R; n.tc = n.c; }   // nothing to say in this view: fade
  }

  /* ── one frame ── */
  const ease = (t) => t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2;
  function draw(now) {
    const run = S.dur ? clamp((now - S.t0) / S.dur, 0, 1) : 1;
    cx.setTransform(S.dpr, 0, 0, S.dpr, 0, 0); cx.clearRect(0, 0, S.W, S.H);
    const V = VIEWS[S.view], fade = clamp((run - 0.35) / 0.5, 0, 1);
    cx.font = `${S.W < 620 ? 10 : 11}px 'IBM Plex Mono', monospace`; cx.textAlign = 'center';
    for (const m of S.marks) {
      if (m.axis) { cx.strokeStyle = `rgba(255,255,255,${(m.zero ? 0.2 : 0.07) * fade})`; cx.lineWidth = 1; cx.beginPath(); cx.moveTo(m.x, 8); cx.lineTo(m.x, S.H - 28); cx.stroke(); cx.fillStyle = `rgba(140,152,176,${fade})`;
        const w = cx.measureText(m.t).width / 2; cx.fillText(m.t, clamp(m.x, w + 2, S.W - w - 2), m.y); }
      else { cx.fillStyle = `rgba(200,208,224,${fade})`; cx.fillText(m.t, m.x, m.y - 12); cx.fillStyle = `rgba(140,152,176,${fade})`; cx.fillText(fin(m.v) ? `${sg(m.v)} %` : '', m.x, m.y); }
    }
    let moving = run < 1;
    for (const n of S.N) {
      const u = ease(clamp((run * 1.35 - n.lag * 0.35), 0, 1));
      n.x = n.sx + (n.tx - n.sx) * u; n.y = n.sy + (n.ty - n.sy) * u; n.dr = n.sr + (n.tr - n.sr) * u; n.a = n.sa + (n.ta - n.sa) * u; n.c = u >= 1 ? n.tc : mix(n.sc, n.tc, u);
      if (n.a < 0.02) continue;
      const dx = REDUCE ? 0 : Math.sin(now / 1400 * n.f + n.p) * 1.1, dy = REDUCE ? 0 : Math.cos(now / 1700 * n.f + n.p * 1.7) * 1.1, h = n === S.hover, R = n.dr * (h ? 1.12 : 1), q = R / 48 * 160;
      cx.globalAlpha = n.a * (S.hover && !h ? 0.55 : 1);
      cx.drawImage(sprite(n.c), n.x + dx - q / 2, n.y + dy - q / 2, q, q);
      if (h) { cx.strokeStyle = '#fff'; cx.lineWidth = 1.6; cx.beginPath(); cx.arc(n.x + dx, n.y + dy, R + 3.5, 0, 7); cx.stroke(); }
      const fs = Math.min(13, R * 0.62); if (fs >= 8.2 && n.t.length * fs * 0.6 < R * 1.9) { cx.font = `600 ${fs.toFixed(1)}px 'IBM Plex Mono', monospace`; cx.fillStyle = 'rgba(4,7,13,.92)'; cx.textBaseline = 'middle'; cx.fillText(n.t, n.x + dx, n.y + dy + 0.5); cx.textBaseline = 'alphabetic'; }
    }
    cx.globalAlpha = 1;
    return moving;
  }
  function loop(now) { S.raf = 0; const mv = draw(now); if (S.on && !document.hidden && (!REDUCE || mv)) S.raf = requestAnimationFrame(loop); }
  const kick = () => { if (!S.raf && S.on && !document.hidden) S.raf = requestAnimationFrame(loop); };

  /* ── the sentence ── */
  function sentence(name) {
    const R = S.N.map((n) => n.r), big = S.N.filter((n) => n.m >= 5000), by = (f) => big.filter((n) => fin(f(n))).sort((a, b) => f(b) - f(a));
    const L = (n) => `<a href="dossier.html?isin=${encodeURIComponent(n.r.isin)}">${esc(nice(n.r))}</a>`;
    if (name === 'today') {
      const v = R.map((r) => r.r1d).filter(fin), up = v.filter((x) => x > 0).length, dn = v.filter((x) => x < 0).length, o = by((n) => n.r.r1d), d = R.map((r) => r.price_date).filter(Boolean).sort().pop();
      return `On ${day(d, { weekday: 'long', day: 'numeric', month: 'long' })} <b>${up}</b> shares rose and <b>${dn}</b> fell. Of the companies worth over 5 bn NOK, ${L(o[0])} rose most, <b>${sg(o[0].r.r1d)} %</b>, and ${L(o[o.length - 1])} fell most, <b>${sg(o[o.length - 1].r.r1d)} %</b>.`;
    }
    if (name === 'year') {
      const v = R.map((r) => r.rytd).filter(fin), m = med(v), o = by((n) => n.r.rytd), ix = extra.osebxYtd;
      return `${VIEWS.year.label} <b>${v.filter((x) => x > 0).length}</b> of ${v.length} shares ${past() ? 'rose. The median was' : 'are up. The median is'} <b>${sg(m)} %</b>${fin(ix) ? ` and Oslo Børs <b>${sg(ix)} %</b>${ix > m + 6 ? ': the largest companies did the lifting' : ''}` : ''}. ${L(o[0])} ${past() ? 'led' : 'leads'} the large ones with ${sg(o[0].r.rytd, 0)} %.`;
    }
    if (name === 'sector') {
      const m = S.marks.filter((q) => fin(q.v)).slice().sort((a, b) => b.v - a.v);
      return m.length < 2 ? '' : `In the last session <b>${esc(m[0].t)}</b> did best, a median of ${sg(m[0].v)} %, and <b>${esc(m[m.length - 1].t)}</b> worst, ${sg(m[m.length - 1].v)} %. Size is market value.`;
    }
    if (name === 'reports') {
      const c = new Map(); for (const r of R) if (r.next_report) c.set(r.next_report, (c.get(r.next_report) || 0) + 1);
      const top = [...c].sort((a, b) => b[1] - a[1])[0], Q = Reading.season(extra.read || new Map()), g = S.N.filter((n) => n.code === 'good'), w = S.N.filter((n) => n.code === 'weak');
      return `<b>${Q.list.length}</b> companies report this season. We think <b>${Q.good}</b> are likely to beat the analysts (${g.slice(0, 3).map(L).join(', ')} are the largest) and <b>${Q.weak}</b> to miss (${w.slice(0, 3).map(L).join(', ')}). The busiest day is ${day(top[0], { weekday: 'long', day: 'numeric', month: 'long' })}, with <b>${top[1]}</b>.`;
    }
    const g = S.N.filter((n) => fin(n.grow)), m = med(g.map((n) => n.grow)), o = by((n) => n.grow), pace = (x) => Math.abs(x) < 0.75 ? 'stand still' : `${x > 0 ? 'grow' : 'shrink'} ${num(Math.abs(x), 1)} % a year`;
    return `The median price assumes earnings <b>${pace(m)}</b> for ten years (${g.length} companies with an estimate for next year). ${L(o[0])} needs ${sg(o[0].grow, 0)} % a year; ${L(o[o.length - 1])} is priced as if they ${pace(o[o.length - 1].grow)}.`;
  }

  function show(name, first) {
    if (!S.ready) { S.want = name; S.chips.forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.v === name))); return; }
    S.view = name; layout(name);
    S.t0 = performance.now(); S.dur = REDUCE ? 0 : first ? 2100 : 1250;
    if (REDUCE) for (const n of S.N) n.lag = 0;
    sayEl.innerHTML = sentence(name);
    S.chips.forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.v === name)));
    cv.setAttribute('aria-label', `Every company on Oslo Børs, ${VIEWS[name].label.toLowerCase()}. ${sayEl.textContent}`);
    hide(); kick();
  }

  /* ── hover, tap ── */
  function pick(px, py, slack) { let b = null, bd = 1e9; for (const n of S.N) { if (n.a < 0.5) continue; const d = Math.hypot(n.x - px, n.y - py) - n.dr; if (d < slack && d < bd) { bd = d; b = n; } } return b; }
  function hide() { S.hover = null; tip.hidden = true; cv.style.cursor = ''; }
  function showTip(n, touch) {
    S.hover = n; const r = n.r, V = VIEWS[S.view];
    const extraLine = S.view === 'priced' && fin(n.grow) ? `the price assumes ${sg(n.grow)} % a year` : S.view === 'reports' && r.next_report ? `reports ${day(r.next_report, { weekday: 'short', day: 'numeric', month: 'short' })}${fin(n.chance) ? ` · ${n.chance} % chance of a beat` : ''}` : r.next_report ? `next report ${day(r.next_report, { day: 'numeric', month: 'short' })}` : '';
    tip.innerHTML = `<b>${esc(n.t)}</b> <span>${esc(nice(r))}</span><div><i class="${r.r1d > 0 ? 'u' : r.r1d < 0 ? 'd' : ''}">${sg(r.r1d)} %</i> last session · <i class="${r.rytd > 0 ? 'u' : r.rytd < 0 ? 'd' : ''}">${sg(r.rytd, 0)} %</i> ${VIEWS.year.label.replace(/^[TI]/, (c) => c.toLowerCase())}</div>
      <small>NOK ${num(r.price_nok, r.price_nok < 10 ? 2 : r.price_nok < 100 ? 1 : 0)} · ${n.m >= 1000 ? num(n.m / 1000, n.m >= 1e5 ? 0 : 1) + ' bn' : num(n.m, 0) + ' m'}${extraLine ? ' · ' + extraLine : ''}</small>${touch ? '<em>Tap again to open the dossier</em>' : ''}`;
    tip.hidden = false; cv.style.cursor = 'pointer';
    const w = tip.offsetWidth, h = tip.offsetHeight, x = clamp(n.x - w / 2, 4, S.W - w - 4), above = n.y - n.dr - h - 12;
    tip.style.left = x + 'px'; tip.style.top = (above > -h * 0.4 ? above : n.y + n.dr + 12) + 'px'; kick();
  }
  function wire() {
    const at = (e) => { const b = cv.getBoundingClientRect(); return [e.clientX - b.left, e.clientY - b.top]; };
    cv.addEventListener('pointermove', (e) => { if (e.pointerType === 'touch') return; const n = pick(...at(e), 7); if (n) { if (n !== S.hover) showTip(n); } else if (S.hover) { hide(); kick(); } });
    cv.addEventListener('pointerleave', (e) => { if (e.pointerType !== 'touch') { hide(); kick(); } });
    cv.addEventListener('click', (e) => {
      const touch = e.pointerType === 'touch' || matchMedia('(hover: none)').matches, n = pick(...at(e), touch ? 14 : 7);
      if (!n) { hide(); kick(); return; }
      if (!touch || n === S.hover) location.href = 'dossier.html?isin=' + encodeURIComponent(n.r.isin); else showTip(n, true);
    });
  }
  function size() {
    const b = cv.parentElement.getBoundingClientRect(); S.W = Math.round(b.width); S.H = Math.round(b.height); S.dpr = Math.min(window.devicePixelRatio || 1, 2);
    cv.width = S.W * S.dpr; cv.height = S.H * S.dpr; cv.style.width = S.W + 'px'; cv.style.height = S.H + 'px';
  }

  // the waiting sky: the seeded positions `start` begins from, faint and still coming
  const seeded = () => { let seed = 7; return () => (seed = (seed * 16807) % 2147483647) / 2147483647; };
  function dust(now) {
    if (S.ready) return;
    cx.setTransform(S.dpr, 0, 0, S.dpr, 0, 0); cx.clearRect(0, 0, S.W, S.H); const r = seeded();
    for (let i = 0; i < 280; i++) { const x = r() * S.W, y = r() * S.H, f = r(), g = r(), p = r(); cx.globalAlpha = 0.16 + 0.2 * (REDUCE ? 0.5 : 0.5 + 0.5 * Math.sin(now / 700 * (0.6 + g) + p * 6.3)); cx.fillStyle = '#9fb0cc'; cx.beginPath(); cx.arc(x, y, 1 + f, 0, 7); cx.fill(); }
    cx.globalAlpha = 1; if (!REDUCE) requestAnimationFrame(dust);
  }
  function wait(els) {
    cv = els.canvas; cx = cv.getContext('2d'); tip = els.tip; sayEl = els.say; S.chips = [...els.chips]; S.want = 'today';
    size(); S.chips.forEach((b) => b.addEventListener('click', () => show(b.dataset.v))); requestAnimationFrame(dust);
  }
  function start(els, rows, x) {
    if (!cv) wait(els);
    extra = x || {}; size();
    const G = window.DossierAssume, FIN = /^Banks|^Insurance|Financial Conglomerates|Credit Services|Capital Markets|Asset Management/;
    const rnd = seeded();
    S.N = rows.filter((r) => +r.mcap_mnok > 0 && r.ticker).map((r) => {
      const g = G && fin(r.pe_fwd) && r.pe_fwd > 0 && +r.eps_n >= 2 && !FIN.test(r.industry || '') ? G.growthIn(window.INTEL.peFwd(r), 0.09).g * 100 : null, w = extra.read && extra.read.get(r.isin);
      return { r, t: r.ticker, m: +r.mcap_mnok, grow: g, code: w ? w.report.code : 'none', chance: w ? w.report.chance : null, x: rnd() * S.W, y: rnd() * S.H, dr: 1.4, a: 0.3, c: MIDC, lag: rnd(), f: 0.6 + rnd() * 0.9, p: rnd() * 6.3 };
    }).sort((a, b) => b.m - a.m);
    if (S.N.length < 20) return false;
    S.last = S.N.map((n) => n.r.price_date).filter(Boolean).sort().pop();
    if (past()) S.chips.forEach((c) => { if (c.dataset.v === 'year') c.textContent = VIEWS.year.label; });
    S.ready = true; wire(); show(S.want, true);
    if ('IntersectionObserver' in window) new IntersectionObserver((es) => { S.on = es[0].isIntersecting; if (S.on) kick(); }, { rootMargin: '80px' }).observe(cv);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) kick(); });
    let t = null, w0 = innerWidth; addEventListener('resize', () => { if (innerWidth === w0) return; w0 = innerWidth; clearTimeout(t); t = setTimeout(() => { size(); show(S.view); }, 160); });
    return true;
  }
  window.HomeSky = { wait, start, show, state: S, VIEWS };
})();
