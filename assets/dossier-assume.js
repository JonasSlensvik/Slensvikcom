/* dossier-assume.js — the dossier's "What the Price Assumes" (T-95, 2026-12-27; the idea comes from Stereo, archived in ENEXT
   research/stereo): today's price turned into the one number you would have to believe, set against what is happening.

   Banks, insurers and other financials: the return on equity the price needs for ever.
       fair P/B = (ROE − g) / (CoE − g)   →   ROE priced in = g + P/B × (CoE − g)
     The other way round, what a buyer earns if the return stays where it is: g + (ROE − g) / P/B.
   Everyone else: the growth in earnings the price needs for ten years, solved from next year's consensus EPS (E):
       value = Σ E (1+g)^(t−1) × (1 − g/r) / (1+k)^t  over ten years, then 2 % growth for ever
     where k = the cost of equity and r = the return on new investment (25 % for all: growth has to be paid for; shrinking
     earnings are simply paid out). And what a buyer earns if earnings stand still: the k that solves it at g = 0.
   The defaults: g for ever 2 %, cost of equity 9 % (9.1 % for financials, as the bank models use). The slider moves it.

   The landscape is value ÷ price for every pair of growth (or ROE) and cost of equity; the white line is where they are equal.
   Rows: api.stock_overview (every stock; peers by DossierPeers.pick, the same peers as the peers panel), api.model_latest
   (our models' EPS and ROE), api.financials_key (sales growth). DossierAssume.render(isin) resolves to what it found, or null. */
(function () {
  'use strict';
  const I = window.INTEL, $ = (id) => document.getElementById(id);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 0) => !fin(v) ? '—' : (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + Math.abs(+v).toFixed(dp);
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const median = (xs) => { const a = xs.filter(fin).map(Number).sort((x, y) => x - y), n = a.length; return !n ? null : n % 2 ? a[(n - 1) / 2] : (a[n / 2 - 1] + a[n / 2]) / 2; };

  const GT = 0.02, YEARS = 10, RNEW = 0.25, K_FIN = 0.091, K_OTHER = 0.09, KLO = 0.06, KHI = 0.12;
  const isFinancial = (me) => /^Banks|^Insurance|Financial Conglomerates|Credit Services|Capital Markets|Asset Management/.test(me.industry || '');

  /* ── the arithmetic ── */
  const payout = (g) => g > 0 ? 1 - g / RNEW : 1;
  // value of one krone of next year's earnings at growth g for ten years, cost of equity k
  function worth(g, k) {
    let v = 0, e = 1, d = 1;
    for (let t = 1; t <= YEARS; t++) { d *= 1 + k; v += e * payout(g) / d; e *= 1 + g; }
    return v + e * payout(GT) / (k - GT) / d;
  }
  const bisect = (f, lo, hi) => { for (let i = 0; i < 60; i++) { const m = (lo + hi) / 2; if (f(m) < 0) lo = m; else hi = m; } return (lo + hi) / 2; };
  const GLO = -0.35, GHI = RNEW - 0.002;
  function growthIn(pe, k) {                       // { g, cap }: cap = −1 below the scale, +1 above it
    if (worth(GHI, k) < pe) return { g: GHI, cap: 1 };
    if (worth(GLO, k) > pe) return { g: GLO, cap: -1 };
    return { g: bisect((g) => worth(g, k) - pe, GLO, GHI), cap: 0 };
  }
  const standStill = (pe) => worth(0, 0.021) < pe ? null : worth(0, 0.6) > pe ? 0.6 : bisect((k) => pe - worth(0, k), 0.021, 0.6);
  const roeIn = (pb, k) => GT + pb * (k - GT);
  const fairPb = (roe, k) => (roe - GT) / (k - GT);

  const S = { me: null, mod: null, peers: [], basis: '', k: K_OTHER, mode: null, sales: null };

  function base(me, mod) {                          // what the price is divided by
    if (isFinancial(me)) {
      const f = mod && mod.value && mod.value.pb_fair;
      const pb = f && fin(f.bvps) && fin(me.price_nok) ? me.price_nok / f.bvps : fin(me.pb) && me.pb > 0 ? +me.pb : null;
      return pb ? { mode: 'roe', pb, roe: fin(me.roe) ? +me.roe : null, roeModel: f && fin(f.roe) ? +f.roe : null } : null;
    }
    if (fin(me.pe_fwd) && +me.pe_fwd > 0) return { mode: 'growth', pe: I.peFwd(me), on: 'next year’s consensus EPS', eps: me.price_nok / me.pe_fwd, fwd: true, beside: me.beside > 0 ? +me.beside : 0 };
    if (!fin(me.pe_fwd) && fin(me.pe_ttm) && +me.pe_ttm > 0) return { mode: 'growth', pe: +me.pe_ttm, on: 'the last four quarters’ EPS', eps: me.price_nok / me.pe_ttm, fwd: false };
    return null;
  }

  /* ── one reading of everything at the cost of equity on the slider ── */
  function read(k) {
    const { me, mod, B } = S, out = { k };
    if (B.mode === 'roe') {
      out.x = roeIn(B.pb, k) * 100;
      out.buyer = fin(B.roe) ? (GT + (B.roe / 100 - GT) / B.pb) * 100 : null;
      out.peers = S.peers.map((p) => ({ p, x: fin(p.pb) && p.pb > 0 ? roeIn(+p.pb, k) * 100 : null })).filter((q) => fin(q.x));
    } else {
      const r = growthIn(B.pe, k);
      out.x = r.g * 100; out.cap = r.cap;
      const s = standStill(B.pe); out.buyer = s == null ? null : s * 100;
      out.peers = S.peers.filter((p) => !isFinancial(p)).map((p) => ({ p, x: fin(p.pe_fwd) && p.pe_fwd > 0 ? growthIn(I.peFwd(p), k).g * 100 : null })).filter((q) => fin(q.x));
      const y = mod && B.fwd && (mod.years || []).slice(-1)[0];
      if (y && fin(y.eps) && y.eps > 0) { const m = growthIn((me.price_nok - (B.beside || 0)) / y.eps, k); out.model = { x: m.g * 100, cap: m.cap, eps: +y.eps, fy: y.fy }; }
      else if (y && fin(y.eps)) out.model = { x: null, eps: +y.eps, fy: y.fy };
    }
    out.peerMed = out.peers.length >= 4 ? median(out.peers.map((q) => q.x)) : null;
    return out;
  }

  const pace = (x, cap) => cap > 0 ? `grow more than ${num(x, 0)} % a year` : cap < 0 ? `shrink more than ${num(-x, 0)} % a year`
    : Math.abs(x) < 0.75 ? 'stand still' : `${x > 0 ? 'grow' : 'shrink'} ${num(Math.abs(x), 1)} % a year`;

  function lead(R) {
    const { me, B } = S, px = `At NOK ${num(me.price_nok, me.price_nok < 10 ? 2 : me.price_nok < 100 ? 1 : 0)}`;
    if (B.mode === 'roe') {
      const facts = [];
      if (fin(B.roe)) facts.push(`It earned <b>${num(B.roe, 1)} %</b> over the last four quarters${fin(B.roeModel) ? `, and our model has <b>${num(B.roeModel, 1)} %</b> over the next four` : ''}.`);
      if (fin(R.buyer) && B.roe > 2) facts.push(`If it keeps that up, a buyer today earns <b>${num(R.buyer, 1)} %</b> a year.`);
      return `${px} the price assumes ${esc(me.ticker)} earns <em>${num(R.x, 1)} % on its equity for ever</em>. ${facts.join(' ')}`;
    }
    const s = [`${px} the price assumes earnings <em>${pace(R.x, R.cap)}${/stand still/.test(pace(R.x, R.cap)) ? ' for ten years' : ', ten years running'}</em>, counted from ${B.on}${B.beside ? `, when the NOK ${num(B.beside, 0)} that stand for its part of ${esc(me.beside_what)} are taken off first` : ''}.`];
    if (R.model && fin(R.model.x)) s.push(`Our model has ${num(R.model.eps, 2)} for ${R.model.fy} where the analysts have ${num(B.eps, 2)}: on ours, earnings must ${pace(R.model.x, R.model.cap)}.`);
    else if (R.model) s.push(`Our model has a loss for ${R.model.fy}, so on our numbers no growth rate explains the price.`);
    if (fin(R.buyer)) s.push(`If earnings only stood still, a buyer today would earn <b>${num(R.buyer, 1)} %</b> a year.`);
    return s.join(' ');
  }

  /* ── the rows: what is priced in, against what is happening, on one axis ── */
  function rows(R) {
    const { me, B } = S, L = [];
    const priced = B.mode === 'roe' ? 'Priced in, for ever' : 'Priced in, ten years';
    L.push({ lab: priced, sub: B.mode === 'roe' ? `at ${num(B.pb, 2)}× book value` : `at ${num(B.pe, 1)}× ${B.fwd ? 'next year’s' : 'last year’s'} earnings`, x: R.x, cap: R.cap, main: true });
    if (B.mode === 'roe') {
      if (fin(B.roe)) L.push({ lab: 'Earned, last four quarters', sub: 'return on equity', x: B.roe });
      if (fin(B.roeModel)) L.push({ lab: 'Our model, next four', sub: 'return on equity', x: B.roeModel, model: true });
    } else {
      if (R.model && fin(R.model.x)) L.push({ lab: 'Priced in, on our model’s EPS', sub: `${num(R.model.eps, 2)} for ${R.model.fy}, not ${num(B.eps, 2)}`, x: R.model.x, cap: R.model.cap, model: true });
      if (fin(me.eps_growth_fwd) && +me.eps_n >= 2) L.push({ lab: 'Analysts, EPS next year', sub: `${me.eps_n} analysts, one year only`, x: +me.eps_growth_fwd });
      if (fin(me.rev_growth_fwd) && +me.eps_n >= 2) L.push({ lab: 'Analysts, sales next year', sub: 'one year only', x: +me.rev_growth_fwd });
      if (S.sales) L.push({ lab: `Sales, ${S.sales.y0}–${S.sales.y1}`, sub: S.sales.x < -12 || S.sales.x > 40 ? 'a year, as reported, with what it has sold and bought' : 'a year, as reported', x: S.sales.x });
    }
    if (R.peerMed != null) L.push({ lab: `Priced into ${R.peers.length} peers`, sub: esc(S.basis), x: R.peerMed, dots: R.peers });
    const [lo, hi] = S.axis, X = (v) => clamp((v - lo) / (hi - lo) * 100, 0, 100);
    const unit = '%';
    const marks = L.map((r) => {
      const off = r.x < lo ? '←' : r.x > hi ? '→' : '';
      return `<div class="pa-row${r.main ? ' main' : ''}"><span class="lab">${r.lab}<small>${r.sub}</small></span>
        <span class="trk">${r.dots ? r.dots.map((q) => `<a class="dot" href="dossier.html?isin=${encodeURIComponent(q.p.isin)}" style="left:${X(q.x).toFixed(2)}%" title="${esc(q.p.ticker)} ${B.mode === 'roe' ? num(q.x, 1) : sg(q.x, 1)} %"></a>`).join('') : ''}
          <i class="mk${r.main ? ' main' : r.model ? ' model' : r.dots ? ' med' : ''}" style="left:${X(r.x).toFixed(2)}%"></i></span>
        <span class="v">${r.cap > 0 ? '&gt; ' : r.cap < 0 ? '&lt; ' : ''}${B.mode === 'roe' ? num(r.x, 1) : sg(r.x, 1)} ${unit}${off ? ` <small>${off} off the scale</small>` : r.dots ? ' <small>median</small>' : ''}</span></div>`;
    }).join('');
    const ticks = []; const step = hi - lo > 40 ? 10 : hi - lo > 18 ? 5 : 2;
    for (let t = Math.ceil(lo / step) * step; t <= hi + 1e-9; t += step) ticks.push(`<span style="left:${X(t).toFixed(2)}%">${B.mode === 'roe' ? num(t, 0) : sg(t, 0)}</span>`);
    return `<div class="pa-rows" style="--px:${X(R.x).toFixed(3)}">${marks}<div class="pa-row ax"><span class="lab"></span><span class="trk">${ticks.join('')}</span><span class="v">${B.mode === 'roe' ? '% ROE' : '% a year'}</span></div></div>`;
  }

  /* ── the landscape: value ÷ price for every growth (or ROE) and cost of equity ── */
  // diverging: worth less than the price warm, worth more cool, a neutral grey where they are equal
  const COLD = [26, 98, 131], WARM = [128, 56, 54], MID = [25, 31, 43];
  function shade(ratio) {
    const t = clamp(Math.log2(Math.max(ratio, 1e-3)) / 1.15, -1, 1), a = Math.pow(Math.abs(t), 0.8), P = t > 0 ? COLD : WARM;
    return [0, 1, 2].map((i) => Math.round(MID[i] + (P[i] - MID[i]) * a));
  }
  const ratioAt = (x, k) => S.B.mode === 'roe' ? fairPb(x / 100, k) / S.B.pb : worth(clamp(x / 100, GLO, GHI), k) / S.B.pe;
  function lineAt(k, mult) {                        // the x where value = mult × price
    if (S.B.mode === 'roe') return roeIn(S.B.pb * mult, k) * 100;
    const r = growthIn(S.B.pe * mult, k); return r.cap ? null : r.g * 100;
  }
  const M = { l: 46, r: 12, t: 14, b: 34 };
  function landscape(R) {
    const host = $('paLand'), W = Math.max(260, host.clientWidth), H = Math.round(clamp(W * 0.62, 250, 360));
    const pw = W - M.l - M.r, ph = H - M.t - M.b, [lo, hi] = S.axis;
    const X = (x) => M.l + (x - lo) / (hi - lo) * pw, Y = (k) => M.t + (k - KLO) / (KHI - KLO) * ph;   // cheap money on top
    let cv = host.querySelector('canvas');
    if (!cv || cv._w !== W) {
      host.innerHTML = '<canvas></canvas><svg></svg><div class="pa-tip" hidden></div>';
      cv = host.querySelector('canvas'); cv._w = W;
      const nx = 110, ny = 64, off = document.createElement('canvas'); off.width = nx; off.height = ny;
      const cx = off.getContext('2d'), im = cx.createImageData(nx, ny);
      for (let j = 0; j < ny; j++) for (let i = 0; i < nx; i++) {
        const c = shade(ratioAt(lo + (i + 0.5) / nx * (hi - lo), KLO + (j + 0.5) / ny * (KHI - KLO))), o = (j * nx + i) * 4;
        im.data[o] = c[0]; im.data[o + 1] = c[1]; im.data[o + 2] = c[2]; im.data[o + 3] = 255;
      }
      cx.putImageData(im, 0, 0);
      const dpr = Math.min(window.devicePixelRatio || 1, 2); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + 'px'; cv.style.height = H + 'px';
      const g = cv.getContext('2d'); g.scale(dpr, dpr); g.imageSmoothingEnabled = true; g.imageSmoothingQuality = 'high';
      g.beginPath(); g.roundRect ? g.roundRect(M.l, M.t, pw, ph, 6) : g.rect(M.l, M.t, pw, ph); g.clip();
      g.drawImage(off, M.l, M.t, pw, ph);
      bindHover(host, { X, Y, lo, hi, pw, ph, W, H });
    }
    const path = (mult) => {
      const pts = [];
      for (let j = 0; j <= 48; j++) { const k = KLO + j / 48 * (KHI - KLO), x = lineAt(k, mult); if (x != null && x >= lo && x <= hi) pts.push([X(x), Y(k)]); }
      return pts;
    };
    const d = (p) => p.map((q, i) => (i ? 'L' : 'M') + q[0].toFixed(1) + ' ' + q[1].toFixed(1)).join('');
    let s = '';
    for (const [m, t] of [[0.5, 'half the price'], [2, 'twice the price']]) {
      const p = path(m); if (p.length < 6) continue;
      s += `<path d="${d(p)}" class="iso"/>`; const q = p[Math.floor(p.length * (m < 1 ? 0.72 : 0.3))];
      const left = m < 1 ? q[0] - 6 > M.l + 92 : q[0] + 6 > M.l + pw - 100;      // the side with room for the words
      s += `<text x="${q[0] + (left ? -6 : 6)}" y="${q[1] + (left === (m < 1) ? 0 : 12)}" text-anchor="${left ? 'end' : 'start'}" class="isot">${t}</text>`;
    }
    const p1 = path(1);
    if (p1.length > 2) s += `<path d="${d(p1)}" class="eq0"/><path d="${d(p1)}" class="eq"/>`;
    for (let k = KLO; k <= KHI + 1e-9; k += 0.01) s += `<text x="${M.l - 8}" y="${Y(k) + 3.5}" text-anchor="end">${Math.round(k * 100)} %</text>`;
    const step = hi - lo > 40 ? 10 : 5;
    for (let t = Math.ceil(lo / step) * step; t <= hi + 1e-9; t += step) s += `<text x="${X(t)}" y="${H - M.b + 15}" text-anchor="middle">${S.B.mode === 'roe' ? num(t, 0) : sg(t, 0)}</text>`;
    s += `<text x="${M.l + pw / 2}" y="${H - 4}" text-anchor="middle" class="axl">${S.B.mode === 'roe' ? 'return on equity for ever, %' : 'growth in earnings a year for ten years, %'}</text>`;
    // where today's facts sit: the last year's return, or our model's EPS, dropped onto the line
    const pin = (x, k, cls, t, side, dy = 0) => { if (x < lo || x > hi || k < KLO || k > KHI) return ''; const e = side > 0 ? 'start' : 'end';
      return `<circle cx="${X(x)}" cy="${Y(k)}" r="5" class="${cls}"/><text x="${X(x) + side * 10}" y="${Y(k) + 4 + dy}" text-anchor="${e}" class="pint">${t}</text>`; };
    if (S.B.mode === 'roe' && fin(S.B.roe) && fin(R.buyer)) s += pin(S.B.roe, R.buyer / 100, 'pf', `${W < 420 ? '' : `keeps earning ${num(S.B.roe, 1)} % `}→ ${num(R.buyer, 1)} % a year`, X(S.B.roe) > M.l + pw * 0.55 ? -1 : 1, Math.abs(Y(R.buyer / 100) - Y(R.k)) < 26 ? 20 : 0);
    if (S.B.mode === 'growth' && fin(R.buyer)) s += pin(0, R.buyer / 100, 'pf', `${W < 420 ? '' : 'stands still '}→ ${num(R.buyer, 1)} % a year`, X(0) > M.l + pw * 0.55 ? -1 : 1);
    if (!R.cap && R.x >= lo && R.x <= hi) s += `<line x1="${X(R.x)}" x2="${X(R.x)}" y1="${Y(R.k)}" y2="${M.t + ph}" class="drop"/><circle cx="${X(R.x)}" cy="${Y(R.k)}" r="7" class="pm"/>`;
    s += `<g class="xh" style="display:none"><line class="h"/><line class="v"/></g>`;
    const svg = host.querySelector('svg'); svg.setAttribute('viewBox', `0 0 ${W} ${H}`); svg.setAttribute('width', W); svg.setAttribute('height', H);
    svg.setAttribute('role', 'img'); svg.setAttribute('aria-label', `What the share is worth against its price, by cost of equity and ${S.B.mode === 'roe' ? 'return on equity' : 'growth'}. The table below gives the same line.`);
    svg.innerHTML = s;
  }
  function bindHover(host, G) {
    const svg = host.querySelector('svg'), tip = host.querySelector('.pa-tip');
    const move = (e) => {
      const b = svg.getBoundingClientRect(), px = (e.clientX - b.left) * G.W / b.width, py = (e.clientY - b.top) * G.H / b.height;
      if (px < M.l || px > M.l + G.pw || py < M.t || py > M.t + G.ph) return leave();
      const x = G.lo + (px - M.l) / G.pw * (G.hi - G.lo), k = KLO + (py - M.t) / G.ph * (KHI - KLO), r = ratioAt(x, k);
      const xh = svg.querySelector('.xh'), h = xh.querySelector('.h'), v = xh.querySelector('.v');
      xh.style.display = ''; h.setAttribute('x1', M.l); h.setAttribute('x2', M.l + G.pw); h.setAttribute('y1', py); h.setAttribute('y2', py);
      v.setAttribute('x1', px); v.setAttribute('x2', px); v.setAttribute('y1', M.t); v.setAttribute('y2', M.t + G.ph);
      const val = S.me.price_nok * r;
      tip.innerHTML = `<b>${val > 0 ? `NOK ${num(val, val < 100 ? 1 : 0)}` : 'nothing'}</b><span>${val > 0 ? `${num(Math.abs(r - 1) * 100, 0)} % ${r >= 1 ? 'above' : 'below'} the price` : ''}</span><small>${S.B.mode === 'roe' ? `ROE ${num(x, 1)} %` : `growth ${sg(x, 1)} %`} · cost of equity ${num(k * 100, 1)} %</small>`;
      tip.hidden = false;
      const tw = tip.offsetWidth, th = tip.offsetHeight, sx = px * b.width / G.W, sy = py * b.height / G.H;
      tip.style.left = clamp(sx + 14 + tw > b.width ? sx - tw - 14 : sx + 14, 0, Math.max(0, b.width - tw)) + 'px'; tip.style.top = clamp(sy - th - 10, 0, b.height - th) + 'px';
    };
    const leave = () => { tip.hidden = true; const xh = svg.querySelector('.xh'); if (xh) xh.style.display = 'none'; };
    svg.addEventListener('pointermove', move); svg.addEventListener('pointerdown', move); svg.addEventListener('pointerleave', leave);
  }

  function table() {
    const ks = [0.07, 0.08, 0.09, 0.10, 0.11];
    const cell = (k) => { if (S.B.mode === 'roe') return num(roeIn(S.B.pb, k) * 100, 1); const r = growthIn(S.B.pe, k); return `${r.cap > 0 ? '&gt; ' : r.cap < 0 ? '&lt; ' : ''}${sg(r.g * 100, 1)}`; };
    return `<table class="pa-tbl"><thead><tr><th>If you want</th>${ks.map((k) => `<th>${Math.round(k * 100)} % a year</th>`).join('')}</tr></thead>
      <tbody><tr><td>${S.B.mode === 'roe' ? 'it must earn, % of equity' : 'earnings must grow, % a year'}</td>${ks.map((k) => `<td>${cell(k)}</td>`).join('')}</tr></tbody></table>`;
  }

  function paint() {
    const R = read(S.k);
    $('paLead').innerHTML = lead(R);
    $('paRows').innerHTML = rows(R);
    $('paK').textContent = `${num(S.k * 100, 1)} %`;
    landscape(R);
  }

  const CSS = `
  .pa-lead { font-family: var(--sans); font-size: 17px; line-height: 1.5; color: var(--text2); max-width: 74ch; margin: 2px 0 18px; }
  .pa-lead em { font-style: normal; color: var(--amber); font-weight: 700; } .pa-lead b { color: var(--text1); font-weight: 600; }
  .pa-grid { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 30px; align-items: start; }
  .pa-rows { position: relative; }
  .pa-row { display: grid; grid-template-columns: 178px minmax(0, 1fr) 96px; gap: 14px; align-items: center; min-height: 42px; border-top: 1px solid var(--border); }
  .pa-row:first-child { border-top: 0; }
  .pa-row .lab { font-family: var(--mono); font-size: 11px; color: var(--text2); line-height: 1.35; } .pa-row .lab small { display: block; font-size: 9.5px; color: var(--text3); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .pa-row.main .lab { color: var(--text1); font-weight: 600; }
  .pa-row .trk { position: relative; height: 100%; min-height: 26px; }
  .pa-row .trk::before { content: ''; position: absolute; left: 0; right: 0; top: 50%; height: 1px; background: rgba(255,255,255,0.09); }
  .pa-row .trk::after { content: ''; position: absolute; left: calc(var(--px) * 1%); top: -1px; bottom: -1px; width: 0; border-left: 1.5px dashed rgba(245,166,35,0.45); }
  .pa-row .mk { position: absolute; top: 50%; width: 11px; height: 11px; margin: -5.5px 0 0 -5.5px; border-radius: 50%; background: #23a2d5; box-shadow: 0 0 0 2px #0b0f17; z-index: 2; transition: left .25s; }
  .pa-row .mk.main { width: 15px; height: 15px; margin: -7.5px 0 0 -7.5px; background: var(--amber); box-shadow: 0 0 0 2px #0b0f17, 0 0 14px rgba(245,166,35,.55); }
  .pa-row .mk.model { background: transparent; border: 3px solid #23a2d5; } .pa-row .mk.med { width: 3px; height: 18px; margin: -9px 0 0 -1.5px; border-radius: 2px; background: var(--text1); box-shadow: none; }
  .pa-row .dot { position: absolute; top: 50%; width: 8px; height: 8px; margin: -4px 0 0 -4px; border-radius: 50%; background: rgba(164,173,191,.5); }
  .pa-row .dot::after { content: ''; position: absolute; inset: -8px -4px; } .pa-row .dot:hover { background: var(--text1); z-index: 3; }
  .pa-row .v { font-family: var(--mono); font-size: 12.5px; font-weight: 600; color: var(--text1); text-align: right; font-variant-numeric: tabular-nums; } .pa-row .v small { display: block; font-size: 9px; font-weight: 400; color: var(--text3); }
  .pa-row.main .v { font-size: 15px; }
  .pa-row.ax { min-height: 22px; } .pa-row.ax .trk { min-height: 16px; } .pa-row.ax .trk::before, .pa-row.ax .trk::after { display: none; }
  .pa-row.ax .trk span { position: absolute; top: 2px; transform: translateX(-50%); font-family: var(--mono); font-size: 9.5px; color: var(--text3); } .pa-row.ax .v { font-size: 9.5px; font-weight: 400; color: var(--text3); }
  .pa-land { position: relative; touch-action: pan-y; } .pa-land canvas { display: block; } .pa-land svg { position: absolute; inset: 0; cursor: crosshair; }
  .pa-land text { font-family: var(--mono); font-size: 10px; fill: var(--text3); } .pa-land .axl { fill: var(--text3); }
  .pa-land .iso { fill: none; stroke: rgba(255,255,255,.28); stroke-width: 1; } .pa-land .isot { fill: rgba(255,255,255,.62); font-size: 9.5px; }
  .pa-land .eq0 { fill: none; stroke: rgba(5,8,16,.55); stroke-width: 6; } .pa-land .eq { fill: none; stroke: #fff; stroke-width: 2.2; }
  .pa-land .drop { stroke: var(--amber); stroke-width: 1.5; stroke-dasharray: 3 4; } .pa-land .pm { fill: var(--amber); stroke: #0b0f17; stroke-width: 2.5; }
  .pa-land .pf { fill: #0b0f17; stroke: #fff; stroke-width: 2; } .pa-land .pint { fill: #fff; font-size: 10.5px; paint-order: stroke; stroke: rgba(5,8,16,.72); stroke-width: 3.5px; }
  .pa-land .xh line { stroke: rgba(255,255,255,.4); stroke-width: 1; }
  .pa-tip { position: absolute; z-index: 5; pointer-events: none; background: rgba(9,13,21,.96); border: 1px solid var(--border2); border-radius: 6px; padding: 8px 11px; font-family: var(--mono); white-space: nowrap; }
  .pa-tip[hidden] { display: none; } .pa-tip b { font-size: 14px; color: var(--text1); } .pa-tip span { font-size: 11px; color: var(--text2); margin-left: 8px; } .pa-tip small { display: block; font-size: 10px; color: var(--text3); margin-top: 2px; }
  .pa-ctl { display: flex; align-items: center; gap: 12px; margin: 10px 0 0 46px; font-family: var(--mono); font-size: 11px; color: var(--text2); } .pa-ctl input { flex: 1; min-width: 90px; accent-color: var(--amber); height: 26px; } .pa-ctl b { color: var(--text1); min-width: 52px; text-align: right; font-variant-numeric: tabular-nums; }
  .pa-key { display: flex; flex-wrap: wrap; gap: 5px 16px; margin: 0 0 8px 46px; font-family: var(--mono); font-size: 10px; color: var(--text3); } .pa-key i { display: inline-block; vertical-align: -1px; margin-right: 6px; width: 12px; height: 9px; border-radius: 2px; } .pa-key i.ln { height: 2px; vertical-align: 3px; background: #fff; border-radius: 1px; }
  .pa-tbl { width: 100%; border-collapse: collapse; margin-top: 18px; font-family: var(--mono); font-size: 11.5px; font-variant-numeric: tabular-nums; }
  .pa-tbl th { font-size: 10px; font-weight: 500; color: var(--text3); text-align: right; padding: 0 8px 6px; } .pa-tbl td { text-align: right; padding: 8px; color: var(--text1); border-top: 1px solid var(--border); } .pa-tbl th:first-child, .pa-tbl td:first-child { text-align: left; padding-left: 0; color: var(--text2); }
  @media (max-width: 1000px) { .pa-grid { grid-template-columns: minmax(0, 1fr); gap: 24px; } }
  @media (max-width: 560px) { .pa-lead { font-size: 15px; } .pa-row { grid-template-columns: 116px minmax(0, 1fr) 68px; gap: 8px; min-height: 48px; } .pa-row .lab { font-size: 10.5px; } .pa-row .v { font-size: 11.5px; } .pa-row.main .v { font-size: 13px; }
    .pa-tbl th, .pa-tbl td { padding-left: 3px; padding-right: 3px; font-size: 10px; } .pa-ctl, .pa-key { margin-left: 0; flex-wrap: wrap; } }`;

  function axis(R) {                                // a scale that holds the priced-in number, the facts and most peers
    if (S.B.mode === 'roe') {
      const v = [R.x, S.B.roe, S.B.roeModel].concat(R.peers.map((q) => q.x)).filter(fin);
      return [Math.min(4, Math.floor(Math.min(...v, 6) / 2) * 2), clamp(Math.ceil(Math.max(R.x, S.B.roe || 0, 18) * 1.12 / 2) * 2, 18, 60)];
    }
    const v = [R.x, R.model && R.model.x, S.me.rev_growth_fwd, fin(S.me.eps_growth_fwd) ? clamp(+S.me.eps_growth_fwd, -20, 20) : null, S.sales && clamp(S.sales.x, -15, 20)].filter(fin).map(Number);
    return [clamp(Math.floor(Math.min(...v, -5) / 5) * 5 - 5, -35, -10), clamp(Math.ceil(Math.max(...v, 10) / 5) * 5 + 5, 15, 25)];
  }

  async function render(isin) {
    const sec = $('secAssume'), body = $('paBody'); if (!sec) return null;
    const Q = encodeURIComponent(isin);
    const [all, mods, fk] = await Promise.all([I.overview(), I.once(`model_latest?isin=eq.${Q}`), I.once(`financials_key?isin=eq.${Q}&freq=eq.annual&order=period_end.desc&limit=5`)]);
    const me = (all || []).find((s) => s.isin === isin);
    if (!me || !fin(me.price_nok)) return null;
    const mod = (mods || []).find((m) => m.variant === 'guided') || null, B = base(me, mod);
    if (!document.getElementById('paCss')) { const st = document.createElement('style'); st.id = 'paCss'; st.textContent = CSS; document.head.appendChild(st); }
    if (!B) {
      if (!(+me.eps_n > 0) || isFinancial(me)) return null;                    // nobody follows it: nothing to translate
      sec.style.display = ''; $('paMeta').textContent = `${me.eps_n} analyst${me.eps_n > 1 ? 's' : ''}`;
      body.innerHTML = `<p class="pa-lead" style="margin-bottom:4px">The analysts expect no profit next year, so there is no growth rate to solve for: the price rests on profits further out than their estimates go.</p>`;
      return { none: true };
    }
    const picked = window.DossierPeers && DossierPeers.pick ? DossierPeers.pick(me, all) : { peers: [], basis: '' };
    const yrs = (fk || []).filter((f) => fin(f.revenue) && f.revenue > 0).sort((a, b) => a.period_end < b.period_end ? -1 : 1);
    const a = yrs[0], b = yrs[yrs.length - 1], n = a && b ? +b.period_end.slice(0, 4) - +a.period_end.slice(0, 4) : 0;
    Object.assign(S, { me, mod, B, peers: picked.peers, basis: picked.basis, k: B.mode === 'roe' ? K_FIN : K_OTHER,
      sales: n >= 2 && a.report_ccy === b.report_ccy ? { x: (Math.pow(b.revenue / a.revenue, 1 / n) - 1) * 100, y0: a.period_end.slice(0, 4), y1: b.period_end.slice(0, 4) } : null });
    S.axis = axis(read(S.k));
    sec.style.display = '';
    $('paMeta').textContent = B.mode === 'roe' ? 'price ÷ book value → return on equity' : 'price ÷ earnings → growth';
    body.innerHTML = `<p class="pa-lead" id="paLead" aria-live="polite"></p>
      <div class="pa-grid"><div><div id="paRows"></div>${table()}</div>
        <div><div class="pa-key"><span><i style="background:rgb(${WARM})"></i>worth less than the price</span><span><i style="background:rgb(${COLD})"></i>worth more</span><span><i class="ln"></i>worth exactly the price</span></div>
          <div class="pa-land" id="paLand"></div>
          <label class="pa-ctl">Cost of equity<input type="range" id="paSl" min="6" max="12" step="0.1" value="${(S.k * 100).toFixed(1)}" aria-label="Cost of equity, per cent"><b id="paK"></b></label></div></div>
      <div class="rp-note">${B.mode === 'roe'
        ? `Fair price ÷ book value = (ROE − g) ÷ (cost of equity − g), with g = 2 % for ever. ${mod && mod.value && mod.value.pb_fair ? 'Book value per share is our model’s.' : 'Book value from the latest quarter.'} The cost of equity starts at 9.1 %, as in our bank models.`
        : `Ten years of steady growth from ${B.on}${B.fwd ? ` (NOK ${num(B.eps, 2)})` : ''}, then 2 % for ever, discounted at the cost of equity. Growth is paid for: new investment earns 25 %, the rest of the profit is paid out. At a lower return the price needs more growth than shown.`}
        A translation of the price, not a forecast.</div>`;
    paint();
    $('paSl').addEventListener('input', (e) => { S.k = +e.target.value / 100; paint(); });
    let w = innerWidth, t = null;
    addEventListener('resize', () => { if (Math.abs(innerWidth - w) < 8) return; w = innerWidth; clearTimeout(t); t = setTimeout(paint, 160); });
    const R = read(S.k);
    return { mode: B.mode, x: R.x, cap: R.cap, buyer: R.buyer, peerMed: R.peerMed, me, peers: picked.peers, basis: picked.basis, mod };
  }
  // the sentence alone, for the radar's report drawer: null when there is nothing to translate
  async function say(isin) {
    const [all, mods] = await Promise.all([I.overview(), I.once(`model_latest?isin=eq.${encodeURIComponent(isin)}`)]);
    const me = (all || []).find((s) => s.isin === isin); if (!me || !fin(me.price_nok)) return null;
    const mod = (mods || []).find((m) => m.variant === 'guided') || null, B = base(me, mod); if (!B) return null;
    Object.assign(S, { me, mod, B, peers: [], basis: '', k: B.mode === 'roe' ? K_FIN : K_OTHER, sales: null });
    return lead(read(S.k));
  }
  window.DossierAssume = { render, say, worth, growthIn, roeIn, state: S };
})();
