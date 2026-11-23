/* ═══ learn-ml · chapter 2 · learning with OLS (the Galton / Fama-MacBeth method) ═════════════════════════════
   Data: data/learn/ml-ols.json — 3,920 bank-months of σ and μ over the past and the next 252 trading days (30 Oslo
   banks, 178 month-ends 2011-01 … 2025-10), the latest 12 months to 20 Nov 2026, DNB's daily closes.
   Same maths as the workbook's '2 OLS' sheets: a cross-sectional OLS per month, expanding averages (Fama-MacBeth step 2),
   out of sample with the coefficients of month t − 12 once L regressions are known.
   Colour roles: banks / learned forecast = ice, OLS fit = amber, naive "future = past" = grey.                   */
(function () {
  'use strict';
  const ICE = '#4fc3f7', AMBER = '#f5a623', GREY = '#8a93a6', ICE_SOFT = 'rgba(79,195,247,0.45)', TXT = '#a4adbf', INK = '#e8eef7';
  const ST = { D: null, v: 'sigma', k: 156, L: 36, lag: 12, playing: false, raf: 0, dnbK: 156 };
  let byMonth = [], REG = [], OOS = null, F = {};

  const X = (i) => (ST.v === 'sigma' ? ST.D.panel.sH[i] : ST.D.panel.mH[i]);
  const Y = (i) => (ST.v === 'sigma' ? ST.D.panel.sE[i] : ST.D.panel.mE[i]);
  const NAME = (b) => ST.D.banks[b].name;
  const TK = (b) => ST.D.banks[b].tk;
  const VLAB = () => (ST.v === 'sigma' ? 'volatility σ' : 'mean return μ');
  const mDate = (k) => new Date(ST.D.monthEnds[k] + 'T00:00:00Z');

  // ── the maths ──────────────────────────────────────────────────────────────────────────────────────────────
  function regressAll() {
    const crit = ST.D.critT;
    REG = byMonth.map((rows, k) => {
      const x = rows.map(X), y = rows.map(Y), o = LK.ols(x, y), n = rows.length;
      const s2 = o.sse / (n - 2), seB = Math.sqrt(s2 / o.sxx);
      const sumsq = x.reduce((s, v) => s + v * v, 0), seA = Math.sqrt(s2) * Math.sqrt(sumsq / (n * o.sxx));
      const c = crit[String(n - 2)];
      return { k, n, a: o.a, b: o.b, r2: o.r2, seB, seA, t1: (o.b - 1) / seB, t0: o.a / seA, crit: c,
               sig1: Math.abs((o.b - 1) / seB) > c, sig0: Math.abs(o.a / seA) > c, xbar: o.xbar, ybar: o.ybar };
    });
    let sa = 0, sb = 0;
    REG.forEach((r, i) => { sa += r.a; sb += r.b; r.abar = sa / (i + 1); r.bbar = sb / (i + 1); });
  }
  function outOfSample() {
    const D = ST.D, years = new Map();
    let n = 0, seN = 0, seG = 0, monthsWon = 0, monthsTest = 0, first = null;
    byMonth.forEach((rows, k) => {
      const j = k - ST.lag;
      if (j < ST.L - 1) return;
      if (first == null) first = k;
      const g0 = REG[j].abar, g1 = REG[j].bbar;
      let mN = 0, mG = 0;
      for (const i of rows) {
        const x = X(i), y = Y(i), eN = (y - x) ** 2, eG = (y - (g0 + g1 * x)) ** 2;
        mN += eN; mG += eG;
        const yr = +D.months[k].slice(0, 4);
        const a = years.get(yr) || { n: 0, sN: 0, sG: 0 };
        a.n++; a.sN += eN; a.sG += eG; years.set(yr, a);
      }
      n += rows.length; seN += mN; seG += mG; monthsTest++; if (mG < mN) monthsWon++;
    });
    OOS = { n, mseN: seN / n, mseG: seG / n, red: 1 - seG / seN, won: monthsWon / monthsTest, monthsTest, first,
            years: Array.from(years, ([yr, a]) => ({ yr, n: a.n, mN: a.sN / a.n, mG: a.sG / a.n })).sort((p, q) => p.yr - q.yr) };
  }
  function table1() {
    const N = REG.length, m = (f) => d3.mean(REG, f);
    return { g0: m((r) => r.a), t0: m((r) => Math.abs(r.t0)), s0: m((r) => (r.sig0 ? 1 : 0)), g1: m((r) => r.b), t1: m((r) => Math.abs(r.t1)),
             s1: m((r) => (r.sig1 ? 1 : 0)), r2: m((r) => r.r2), months: N, firms: m((r) => r.n) };
  }

  // ── helpers ────────────────────────────────────────────────────────────────────────────────────────────────
  function frame(el, h, m) {
    const W = el.clientWidth, H = h || el.clientHeight || 300, svg = LK.svg(el, W, H);
    return { svg, g: svg.append('g').attr('transform', `translate(${m.l},${m.t})`), W, H, w: W - m.l - m.r, h: H - m.t - m.b };
  }
  function axisTitle(g, x, y, text, anchor = 'start') {
    g.append('text').attr('x', x).attr('y', y).attr('fill', '#7b8497').attr('font-size', 9.5).attr('text-anchor', anchor).text(text);
  }
  function kpi(label, value, sub, hl) {
    return LK.el('div', { class: 'kpi-t' + (hl ? ' hl' : '') }, LK.el('div', { class: 'l', text: label }),
      LK.el('div', { class: 'v', text: value }), LK.el('div', { class: 's', text: sub || '' }));
  }
  const pct = (v, d = 1) => LK.fmt.pct(v, d);

  // ── step 1a: DNB, one month-end, two windows ───────────────────────────────────────────────────────────────
  let DNB = null;
  function prepDnb() {
    const d = ST.D.dnb, t0 = new Date(d.start + 'T00:00:00Z').getTime();
    const dates = d.dates.map((o) => new Date(t0 + o * 864e5)), px = d.px;
    const ret = px.map((p, i) => (i ? Math.log(p / px[i - 1]) : NaN));
    const mi = ST.D.monthEnds.map((s) => { const t = new Date(s + 'T00:00:00Z').getTime(); let lo = 0, hi = dates.length - 1;
      while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (dates[mid].getTime() <= t) lo = mid; else hi = mid - 1; } return lo; });
    DNB = { dates, px, ret, mi, b: ST.D.banks.findIndex((b) => b.tk === 'DNB') };
  }
  function dnbWindows(k) {
    const pos = DNB.mi[k] + 1, past = DNB.ret.slice(pos - 252, pos), next = DNB.ret.slice(pos, pos + 252);
    const sd = (a) => LK.sd(a) * Math.sqrt(252);
    return { pos, sP: sd(past), sN: sd(next), muP: d3.mean(past) * 252, muN: d3.mean(next) * 252 };
  }
  function renderDnb(el) {
    const m = { l: 52, r: 14, t: 14, b: 30 }, f = frame(el, el.clientHeight, m);
    const x = d3.scaleUtc().domain(d3.extent(DNB.dates)).range([0, f.w]);
    const y = d3.scaleLog().domain(d3.extent(DNB.px)).range([f.h, 0]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(d3.utcYear.every(f.w > 700 ? 1 : 2)).tickFormat(d3.utcFormat('%Y')));
    LK.axis(f.g.append('g'), d3.axisLeft(y).tickValues([10, 20, 50, 100, 200, 500, 1000].filter((v) => v >= y.domain()[0] && v <= y.domain()[1])).tickFormat((v) => LK.fmt.num(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, 6, 10, 'NOK, dividends reinvested (log scale)');
    const bands = f.g.append('g');
    const step = Math.max(1, Math.floor(DNB.px.length / (f.w * 1.5)));
    const pts = [];
    for (let i = 0; i < DNB.px.length; i += step) pts.push([x(DNB.dates[i]), y(DNB.px[i])]);
    f.g.append('path').attr('d', d3.line()(pts)).attr('fill', 'none').attr('stroke', INK).attr('stroke-width', 1.4).attr('opacity', 0.85);
    const cur = f.g.append('g');
    function place(k) {
      const w = dnbWindows(k), a = DNB.dates[w.pos - 252], t = DNB.dates[w.pos - 1], b = DNB.dates[Math.min(DNB.dates.length - 1, w.pos + 251)];
      bands.selectAll('*').remove();
      bands.append('rect').attr('x', x(a)).attr('width', x(t) - x(a)).attr('y', 0).attr('height', f.h).attr('fill', 'rgba(79,195,247,0.13)');
      bands.append('rect').attr('x', x(t)).attr('width', x(b) - x(t)).attr('y', 0).attr('height', f.h).attr('fill', 'rgba(245,166,35,0.12)');
      bands.append('text').attr('x', x(t) - 6).attr('y', 28).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 10).text('past 12m · σ ' + pct(w.sP));
      bands.append('text').attr('x', x(t) + 6).attr('y', 44).attr('text-anchor', 'start').attr('fill', TXT).attr('font-size', 10).text('next 12m · σ ' + pct(w.sN));
      cur.selectAll('*').remove();
      cur.append('line').attr('x1', x(t)).attr('x2', x(t)).attr('y1', 0).attr('y2', f.h).attr('stroke', INK).attr('stroke-width', 1.2);
      cur.append('text').attr('x', x(t)).attr('y', f.h - 6).attr('text-anchor', x(t) > f.w - 70 ? 'end' : 'middle').attr('dx', x(t) > f.w - 70 ? -4 : 0)
        .attr('fill', INK).attr('font-size', 10).text(ST.D.months[k]);
      // the panel's numbers for DNB at this month-end, to show the two agree
      const i = byMonth[k].find((r) => ST.D.panel.b[r] === DNB.b);
      const rd = LK.$('#olsDnbRead');
      rd.replaceChildren(document.createTextNode('DNB at ' + ST.D.monthEnds[k] + ': σ past '), LK.el('b', { text: pct(w.sP, 2) }),
        document.createTextNode(', σ next '), LK.el('b', { text: pct(w.sN, 2) }),
        document.createTextNode(' — the dot DNB contributes to month ' + ST.D.months[k] + ' in step 2' +
          (i != null ? ' (panel: ' + pct(ST.D.panel.sH[i], 2) + ' / ' + pct(ST.D.panel.sE[i], 2) + ').' : '.')));
    }
    const ov = f.g.append('rect').attr('width', f.w).attr('height', f.h).attr('fill', 'transparent').style('cursor', 'ew-resize');
    const pick = (ev) => {
      const t = x.invert(d3.pointer(ev)[0]).getTime();
      let best = 0, bd = Infinity;
      ST.D.monthEnds.forEach((s, k) => { const d = Math.abs(new Date(s + 'T00:00:00Z').getTime() - t); if (d < bd) { bd = d; best = k; } });
      ST.dnbK = best; place(best);
    };
    ov.on('pointerdown', (ev) => { ov.node().setPointerCapture(ev.pointerId); pick(ev); })
      .on('pointermove', (ev) => { if (ev.buttons) pick(ev); });
    place(ST.dnbK);
    LK.legend('#olsDnbLeg', [{ label: 'DNB, dividend-adjusted close', color: INK }, { label: 'past 12 months', color: 'rgba(79,195,247,0.6)', kind: 'rect' },
      { label: 'next 12 months', color: 'rgba(245,166,35,0.6)', kind: 'rect' }]);
  }

  // ── step 1b: the volatility weather map (canvas) ───────────────────────────────────────────────────────────
  let heatOrder = [];
  function renderHeat(el) {
    el.replaceChildren();
    const D = ST.D, nb = heatOrder.length, nm = D.months.length;
    const W = el.clientWidth, narrow = W < 640;
    const label = (b) => (narrow ? D.banks[b].tk : D.banks[b].name);
    const mctx = document.createElement('canvas').getContext('2d');
    mctx.font = '9.5px IBM Plex Mono, monospace';
    const lab = Math.min(W * 0.3, Math.max(...heatOrder.map((b) => mctx.measureText(label(b)).width)) + 14);
    const cell = Math.max(2, (W - lab - 8) / nm), rowH = narrow ? 9 : 11;
    const H = nb * rowH + 26, dpr = Math.min(window.devicePixelRatio || 1, 2);
    el.style.height = H + 'px';
    const cv = LK.el('canvas', { class: 'layer' }); cv.width = Math.round(W * dpr); cv.height = Math.round(H * dpr);
    cv.style.width = W + 'px'; cv.style.height = H + 'px'; el.append(cv);
    const ctx = cv.getContext('2d'); ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const color = d3.scaleSequential().domain([0.08, 0.55]).interpolator(d3.interpolateRgbBasis(['#0b2a40', '#1c6fa3', '#4fc3f7', '#d9f3ff'])).clamp(true);
    const grid = new Map();
    D.panel.m.forEach((k, i) => grid.set(D.panel.b[i] * 1000 + k, i));
    ctx.font = '9.5px IBM Plex Mono, monospace';
    heatOrder.forEach((b, r) => {
      ctx.fillStyle = TXT; ctx.textAlign = 'right';
      ctx.fillText(label(b), lab - 6, r * rowH + rowH - 2);
      for (let k = 0; k < nm; k++) {
        const i = grid.get(b * 1000 + k);
        if (i == null) continue;
        ctx.fillStyle = color(D.panel.sH[i]);
        ctx.fillRect(lab + k * cell, r * rowH + 1, Math.max(1, cell - (cell > 3 ? 0.5 : 0)), rowH - 2);
      }
    });
    ctx.fillStyle = '#7b8497'; ctx.textAlign = 'center';
    for (let k = 0; k < nm; k++) if (D.months[k].endsWith('-01') && (+D.months[k].slice(0, 4)) % (W < 640 ? 3 : 1) === 0)
      ctx.fillText(D.months[k].slice(0, 4), lab + k * cell + cell / 2, nb * rowH + 14);
    const sel = LK.el('div', { style: { position: 'absolute', top: '0', width: Math.max(2, cell) + 'px', height: nb * rowH + 'px',
      border: '1px solid #f5a623', pointerEvents: 'none', boxShadow: '0 0 10px rgba(245,166,35,.45)' } });
    el.append(sel);
    F.heatSel = (k) => { sel.style.left = (lab + k * cell - 1) + 'px'; };
    F.heatSel(ST.k);
    cv.style.cursor = 'pointer';
    const hit = (ev) => {
      const r = cv.getBoundingClientRect(), px = ev.clientX - r.left, py = ev.clientY - r.top;
      const k = Math.floor((px - lab) / cell), row = Math.floor(py / rowH);
      if (k < 0 || k >= nm || row < 0 || row >= nb) return null;
      const b = heatOrder[row], i = grid.get(b * 1000 + k);
      return { k, b, i };
    };
    cv.addEventListener('pointermove', (ev) => {
      const h = hit(ev);
      if (!h || h.i == null) { LK.tip.hide(); return; }
      LK.tip.show(ev, D.banks[h.b].name + ' · ' + D.months[h.k], [{ value: pct(D.panel.sH[h.i]), label: 'σ past 12 months' },
        { value: pct(D.panel.sE[h.i]), label: 'σ next 12 months' }], 'click to study this month');
    });
    cv.addEventListener('pointerleave', () => LK.tip.hide());
    cv.addEventListener('click', (ev) => { const h = hit(ev); if (h) { setMonth(h.k); LK.$('#ols-learn').scrollIntoView({ behavior: LK.reduced ? 'auto' : 'smooth' }); } });
    const ramp = [0.1, 0.2, 0.3, 0.4, 0.5];
    LK.legend('#olsHeatLeg', ramp.map((v) => ({ label: (v === 0.5 ? '≥ ' : '') + pct(v, 0), color: color(v), kind: 'rect' })));
  }

  // ── step 2: one month's scatter, every month's slope, Table 1 ──────────────────────────────────────────────
  function domainXY() {
    const P = ST.D.panel;
    if (ST.v === 'sigma') return [0, Math.min(0.9, d3.quantile(Array.from(P.sH).concat(Array.from(P.sE)).sort(d3.ascending), 0.995) * 1.05)];
    const all = Array.from(P.mH).concat(Array.from(P.mE)).sort(d3.ascending);
    return [d3.quantile(all, 0.005), d3.quantile(all, 0.995)];
  }
  function renderScatter(el) {
    const m = { l: 50, r: 16, t: 12, b: 34 }, f = frame(el, el.clientHeight, m);
    const dom = domainXY(), x = d3.scaleLinear().domain(dom).range([0, f.w]).nice(), y = d3.scaleLinear().domain(dom).range([f.h, 0]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(6).tickFormat((v) => pct(v, 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(6).tickFormat((v) => pct(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, (ST.v === 'sigma' ? 'σ' : 'μ') + ' over the past 12 months (x)', 'end');
    axisTitle(f.g, -42, -2, 'next 12 months (y)');
    const d0 = x.domain();
    f.g.append('line').attr('x1', x(d0[0])).attr('y1', y(d0[0])).attr('x2', x(d0[1])).attr('y2', y(d0[1])).attr('stroke', GREY).attr('stroke-width', 1.2);
    f.g.append('text').attr('class', 'halo').attr('x', x(d0[1]) - 4).attr('y', y(d0[1]) + 14).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 10).text('future = past');
    const fit = f.g.append('line').attr('stroke', AMBER).attr('stroke-width', 2.2);
    const dots = f.g.append('g'), mean = f.g.append('path').attr('d', d3.symbol(d3.symbolDiamond, 70)()).attr('fill', INK).attr('stroke', '#0b0f17').attr('stroke-width', 2);
    const fitLab = f.g.append('text').attr('class', 'halo').attr('fill', TXT).attr('font-size', 10).attr('text-anchor', 'end');   // after the dots: on top
    function update(animate) {
      const rows = byMonth[ST.k], r = REG[ST.k];
      const data = rows.map((i) => ({ i, b: ST.D.panel.b[i], x: X(i), y: Y(i) }));
      const t = animate && !LK.reduced ? d3.transition().duration(260).ease(d3.easeCubicOut) : null;
      const sel = dots.selectAll('g.b').data(data, (d) => d.b);
      const ent = sel.enter().append('g').attr('class', 'b').attr('transform', (d) => `translate(${x(d.x)},${y(d.y)})`).attr('opacity', 0);
      ent.append('circle').attr('r', 12).attr('fill', 'transparent');
      ent.append('circle').attr('class', 'dot').attr('r', 4.5).attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      ent.on('pointermove', (ev, d) => LK.tip.show(ev, NAME(d.b) + ' · ' + ST.D.months[ST.k], [
        { value: pct(d.x, 1), label: 'past 12 months', color: ICE, dot: true }, { value: pct(d.y, 1), label: 'next 12 months' },
        { value: pct(r.a + r.b * d.x, 1), label: 'OLS fit', color: AMBER }])).on('pointerleave', () => LK.tip.hide());
      const all = ent.merge(sel);
      (t ? all.transition(t) : all).attr('transform', (d) => `translate(${x(LK.clamp(d.x, d0[0], d0[1]))},${y(LK.clamp(d.y, d0[0], d0[1]))})`).attr('opacity', 1);
      sel.exit().remove();
      const xs = d3.extent(data, (d) => d.x);
      (t ? fit.transition(t) : fit).attr('x1', x(xs[0])).attr('y1', y(r.a + r.b * xs[0])).attr('x2', x(xs[1])).attr('y2', y(r.a + r.b * xs[1]));
      fitLab.attr('x', x(xs[1])).attr('y', y(r.a + r.b * xs[1]) - 8).text('OLS: ' + LK.fmt.num(r.a, 3) + ' + ' + LK.fmt.num(r.b, 2) + '·x');
      (t ? mean.transition(t) : mean).attr('transform', `translate(${x(r.xbar)},${y(r.ybar)})`);
      const rd = LK.$('#olsScRead');
      rd.replaceChildren(document.createTextNode(ST.D.months[ST.k] + ' · ' + r.n + ' banks · slope '), LK.el('b', { text: LK.fmt.num(r.b, 2) }),
        document.createTextNode(' · intercept '), LK.el('b', { text: LK.fmt.num(r.a, 3) }), document.createTextNode(' · R² '), LK.el('b', { text: pct(r.r2, 0) }),
        document.createTextNode('. A bank 10 points above the average was ' + LK.fmt.num(10 * r.b, 1) + ' points above it a year later.'));
    }
    LK.legend('#olsScLeg', [{ label: 'banks', color: ICE, kind: 'dot' }, { label: 'OLS fit', color: AMBER }, { label: 'naive: future = past', color: GREY },
      { label: 'mean point', color: INK, kind: 'dot' }]);
    F.scUpdate = update;
    update(false);
  }
  function renderSlope(el) {
    const m = { l: 44, r: 16, t: 12, b: 30 }, f = frame(el, el.clientHeight, m);
    const x = d3.scaleUtc().domain([mDate(0), mDate(REG.length - 1)]).range([0, f.w]);
    const lo = Math.min(-0.2, d3.min(REG, (r) => r.b)), hi = Math.max(1.2, d3.max(REG, (r) => r.b));
    const y = d3.scaleLinear().domain([lo, hi]).range([f.h, 0]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(d3.utcYear.every(f.w > 520 ? 2 : 3)).tickFormat(d3.utcFormat('%Y')));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(6), { grid: 1, gridLen: f.w });
    f.g.append('line').attr('x1', 0).attr('x2', f.w).attr('y1', y(1)).attr('y2', y(1)).attr('stroke', GREY).attr('stroke-width', 1.2);
    f.g.append('text').attr('class', 'halo').attr('x', 4).attr('y', y(1) - 5).attr('fill', TXT).attr('font-size', 10).text('1 = naive forecast');
    f.g.append('path').attr('d', d3.line().x((r) => x(mDate(r.k))).y((r) => y(r.b))(REG)).attr('fill', 'none').attr('stroke', ICE_SOFT).attr('stroke-width', 1.2);
    f.g.append('path').attr('d', d3.line().x((r) => x(mDate(r.k))).y((r) => y(r.bbar))(REG)).attr('fill', 'none').attr('stroke', ICE).attr('stroke-width', 2.6);
    const last = REG[REG.length - 1];
    f.g.append('text').attr('class', 'halo').attr('x', f.w - 2).attr('y', y(last.bbar) + 16).attr('text-anchor', 'end').attr('fill', INK).attr('font-size', 10.5)
      .text('learned ḡ₁ = ' + LK.fmt.num(last.bbar, 2));
    const cur = f.g.append('g');
    function update() {
      const r = REG[ST.k], cx = x(mDate(ST.k));
      cur.selectAll('*').remove();
      cur.append('line').attr('x1', cx).attr('x2', cx).attr('y1', 0).attr('y2', f.h).attr('stroke', AMBER).attr('stroke-width', 1).attr('opacity', 0.8);
      cur.append('circle').attr('cx', cx).attr('cy', y(r.b)).attr('r', 4.5).attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      cur.append('circle').attr('cx', cx).attr('cy', y(r.bbar)).attr('r', 4.5).attr('fill', INK).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      LK.$('#olsSlRead').replaceChildren(document.createTextNode(ST.D.months[ST.k] + ': this month’s slope '), LK.el('b', { text: LK.fmt.num(r.b, 2) }),
        document.createTextNode(', learned so far (' + (ST.k + 1) + ' months) '), LK.el('b', { text: LK.fmt.num(r.bbar, 2) }),
        document.createTextNode('. Every month adds one regression to the average.'));
    }
    const ov = f.g.append('rect').attr('width', f.w).attr('height', f.h).attr('fill', 'transparent');
    ov.on('pointermove', (ev) => {
      const t = x.invert(d3.pointer(ev)[0]).getTime();
      const k = LK.clamp(d3.bisector((r) => mDate(r.k).getTime()).center(REG, t), 0, REG.length - 1), r = REG[k];
      LK.tip.show(ev, ST.D.months[k], [{ color: ICE_SOFT, value: LK.fmt.num(r.b, 3), label: 'slope that month' }, { color: ICE, value: LK.fmt.num(r.bbar, 3), label: 'expanding average' },
        { value: pct(r.r2, 0), label: 'R²' }, { value: String(r.n), label: 'banks' }], 'click to study this month');
    }).on('pointerleave', () => LK.tip.hide())
      .on('click', (ev) => { const t = x.invert(d3.pointer(ev)[0]).getTime(); setMonth(LK.clamp(d3.bisector((r) => mDate(r.k).getTime()).center(REG, t), 0, REG.length - 1)); });
    LK.legend('#olsSlLeg', [{ label: 'each month’s slope g₁,t', color: ICE_SOFT }, { label: 'expanding average ḡ₁', color: ICE }, { label: 'naive forecast', color: GREY }]);
    F.slUpdate = update;
    update();
  }
  function renderT1() {
    const t = table1(), th = ST.v === 'sigma' ? ST.D.thesis.sigma : ST.D.thesis.mu, f = LK.fmt;
    const rows = [
      ['Intercept ḡ₀', f.num(t.g0, 3), f.num(th.g0, 2)], ['Mean |t| of the intercept (H₀: g₀ = 0)', f.num(t.t0, 2), f.num(th.t0, 2)],
      ['Share of months with g₀ ≠ 0 (5%)', pct(t.s0, 0), pct(th.s0, 0)], ['Slope ḡ₁', f.num(t.g1, 3), f.num(th.g1, 2)],
      ['Mean |t| of the slope (H₀: g₁ = 1)', f.num(t.t1, 2), f.num(th.t1, 2)], ['Share of months with g₁ ≠ 1 (5%)', pct(t.s1, 0), pct(th.s1, 0)],
      ['Average R²', pct(t.r2, 1), pct(th.r2, 0)], ['Monthly regressions', f.num(t.months, 0), '≈ 450'], ['Average firms per regression', f.num(t.firms, 1), '≈ 150']];
    const tb = LK.el('table', { class: 'lk-table' });
    tb.append(LK.el('thead', null, LK.el('tr', null, LK.el('th', { text: VLAB() }), LK.el('th', { class: 'r', text: 'Banks 2011–2025' }),
      LK.el('th', { class: 'r', text: 'Thesis, all Oslo stocks' }))));
    const body = LK.el('tbody');
    rows.forEach((r, i) => body.append(LK.el('tr', { class: i === 3 || i === 6 ? 'hl' : '' }, r.map((v, j) => LK.el('td', { class: j ? 'r' : '', text: v })))));
    tb.append(body);
    LK.$('#olsT1').replaceChildren(tb);
  }

  // ── step 3: out of sample, today's forecast, robustness ────────────────────────────────────────────────────
  function renderTest() {
    const o = OOS, f = LK.fmt;
    LK.$('#olsKpis').replaceChildren(
      kpi('Bank-months in the test', f.num(o.n, 0), 'from ' + ST.D.months[o.first] + ' · ' + o.monthsTest + ' months'),
      kpi('Error: naive', f.num(o.mseN * 1e4, 1), 'mean squared error × 10⁴'),
      kpi('Error: Galton', f.num(o.mseG * 1e4, 1), 'ḡ₀ + ḡ₁ × past, known at the time'),
      kpi('Reduction', pct(o.red, 0), 'in squared forecast error', true),
      kpi('Months Galton wins', pct(o.won, 0), 'of the test months'));
    renderYears(LK.$('#olsYears'));
    renderToday(LK.$('#olsToday'));
  }
  function renderYears(el) {
    const m = { l: 50, r: 10, t: 24, b: 28 }, f = frame(el, el.clientHeight, m), Y = OOS.years;
    const x = d3.scaleBand().domain(Y.map((d) => d.yr)).range([0, f.w]).padding(0.25), xi = d3.scaleBand().domain([0, 1]).range([0, x.bandwidth()]).padding(0.08);
    const y = d3.scaleLinear().domain([0, d3.max(Y, (d) => Math.max(d.mN, d.mG)) * 1.08]).range([f.h, 0]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).tickValues(Y.map((d) => d.yr).filter((v, i, a) => a.length < 10 || i % 2 === 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(5).tickFormat((v) => LK.fmt.num(v * 1e4, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, -42, -14, 'MSE × 10⁴');
    const bw = Math.min(24, xi.bandwidth());
    Y.forEach((d) => {
      [[d.mN, GREY, 0], [d.mG, ICE, 1]].forEach(([v, c, j]) => {
        const x0 = x(d.yr) + xi(j) + (xi.bandwidth() - bw) / 2, top = y(v), r = Math.min(3, (f.h - top) / 2);
        f.g.append('path').attr('d', `M${x0},${f.h}V${top + r}Q${x0},${top} ${x0 + r},${top}H${x0 + bw - r}Q${x0 + bw},${top} ${x0 + bw},${top + r}V${f.h}Z`).attr('fill', c)
          .on('pointermove', (ev) => LK.tip.show(ev, String(d.yr) + ' · ' + d.n + ' bank-months', [{ color: GREY, value: LK.fmt.num(d.mN * 1e4, 1), label: 'naive' },
            { color: ICE, value: LK.fmt.num(d.mG * 1e4, 1), label: 'Galton' }, { value: pct(1 - d.mG / d.mN, 0), label: 'reduction' }])).on('pointerleave', () => LK.tip.hide());
      });
    });
    LK.legend('#olsYrLeg', [{ label: 'naive: future = past', color: GREY, kind: 'rect' }, { label: 'Galton: ḡ₀ + ḡ₁ · past', color: ICE, kind: 'rect' }]);
  }
  function renderToday(el) {
    const last = REG[REG.length - 1], g0 = last.abar, g1 = last.bbar;
    const rows = ST.D.live.map((r) => { const xv = ST.v === 'sigma' ? r.sH : r.mH; return { b: r.b, x: xv, f: g0 + g1 * xv }; }).sort((p, q) => p.x - q.x);
    const rowH = 15, m = { l: el.clientWidth < 560 ? 70 : 200, r: 18, t: 22, b: 26 }, H = m.t + m.b + rows.length * rowH;
    el.style.height = H + 'px';
    const f = frame(el, H, m);
    const ext = d3.extent(rows.flatMap((r) => [r.x, r.f]));
    const x = d3.scaleLinear().domain([Math.min(0, ext[0]), ext[1] * 1.05]).range([0, f.w]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${rows.length * rowH})`), d3.axisBottom(x).ticks(6).tickFormat((v) => pct(v, 0)),
      { grid: 1, gridLen: -rows.length * rowH, horizontal: false });
    if (Math.abs(1 - g1) > 0.05) {
      const fix = g0 / (1 - g1);
      if (fix > x.domain()[0] && fix < x.domain()[1]) {
        f.g.append('line').attr('x1', x(fix)).attr('x2', x(fix)).attr('y1', -14).attr('y2', rows.length * rowH).attr('stroke', AMBER).attr('stroke-width', 1).attr('opacity', 0.7);
        f.g.append('text').attr('x', x(fix)).attr('y', -6).attr('text-anchor', 'middle').attr('fill', TXT).attr('font-size', 10)
          .text('forecast = past at ' + pct(fix, 0) + ': banks are pulled towards it');
      }
    }
    rows.forEach((r, i) => {
      const yy = i * rowH + rowH / 2;
      f.g.append('text').attr('x', -8).attr('y', yy + 3.5).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 9.5)
        .text(el.clientWidth < 560 ? TK(r.b) : NAME(r.b));
      f.g.append('line').attr('x1', x(r.x)).attr('x2', x(r.f)).attr('y1', yy).attr('y2', yy).attr('stroke', 'rgba(255,255,255,0.25)').attr('stroke-width', 1.5);
      f.g.append('circle').attr('cx', x(r.x)).attr('cy', yy).attr('r', 4).attr('fill', GREY).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      f.g.append('circle').attr('cx', x(r.f)).attr('cy', yy).attr('r', 4.5).attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      f.g.append('rect').attr('x', 0).attr('y', yy - rowH / 2).attr('width', f.w).attr('height', rowH).attr('fill', 'transparent')
        .on('pointermove', (ev) => LK.tip.show(ev, NAME(r.b), [{ color: GREY, dot: true, value: pct(r.x, 1), label: 'past 12 months' },
          { color: ICE, dot: true, value: pct(r.f, 1), label: 'Galton forecast, next 12 months' }, { value: LK.fmt.spct(r.f - r.x, 1), label: 'change' }]))
        .on('pointerleave', () => LK.tip.hide());
    });
    LK.legend('#olsTodayLeg', [{ label: 'past 12 months, to ' + ST.D.liveDate, color: GREY, kind: 'dot' }, { label: 'Galton forecast: ' + LK.fmt.num(g0, 3) + ' + ' + LK.fmt.num(g1, 2) + ' × past', color: ICE, kind: 'dot' }]);
  }
  function renderRob() {
    const t = LK.el('table', { class: 'lk-table' });
    t.append(LK.el('thead', null, LK.el('tr', null, ['Variable', 'Returns', 'Past window', 'Regressions', 'ḡ₀', 'ḡ₁', 'R²', 'Test months', 'Galton ÷ naive']
      .map((h, i) => LK.el('th', { class: i > 2 ? 'r' : '', text: h })))));
    const tb = LK.el('tbody');
    for (const r of ST.D.robust) tb.append(LK.el('tr', { class: r.freq === 'Daily' && r.H === '12 months' ? 'hl' : '' },
      [r.variable, r.freq, r.H, String(r.months), LK.fmt.num(r.g0, 3), LK.fmt.num(r.g1, 3), pct(r.r2, 1), String(r.oos), LK.fmt.num(r.ratio, 2)]
        .map((v, i) => LK.el('td', { class: i > 2 ? 'r' : '', text: v }))));
    t.append(tb);
    LK.$('#olsRob').replaceChildren(t);
  }

  // ── orchestration ──────────────────────────────────────────────────────────────────────────────────────────
  function setMonth(k) {
    ST.k = LK.clamp(k, 0, REG.length - 1);
    LK.$('#olsMonth').value = ST.k; LK.$('#olsMonthV').textContent = ST.D.months[ST.k];
    F.scUpdate && F.scUpdate(true); F.slUpdate && F.slUpdate(); F.heatSel && F.heatSel(ST.k);
  }
  function stop() { ST.playing = false; if (ST.raf) clearTimeout(ST.raf); ST.raf = 0; LK.$('#olsPlay').textContent = '▶ Play the months'; }
  function play() {
    if (ST.playing) { stop(); return; }
    ST.playing = true; LK.$('#olsPlay').textContent = '❚❚ Pause';
    if (ST.k >= REG.length - 1) setMonth(0);
    const tick = () => {
      if (!ST.playing) return;
      if (ST.k >= REG.length - 1) { stop(); return; }
      setMonth(ST.k + 1);
      ST.raf = setTimeout(tick, 140);
    };
    ST.raf = setTimeout(tick, 140);
  }
  function setVar(v) {
    ST.v = v; regressAll(); outOfSample();
    seg(); renderT1(); F.sc.redraw(); F.sl.redraw(); renderTest();
  }
  function seg() {
    LK.$('#olsVar').replaceChildren(...[['sigma', 'Volatility σ'], ['mu', 'Mean return μ']].map(([v, l]) =>
      LK.el('button', { type: 'button', class: ST.v === v ? 'on' : '', text: l, onclick: () => { if (ST.v !== v) setVar(v); } })));
  }
  function hero() {
    const t = table1(), r = LK.$('#resOLS');
    if (r) r.replaceChildren(document.createTextNode('Learned slope '), LK.el('b', { text: LK.fmt.num(t.g1, 2) }),
      document.createTextNode(' (thesis 0.86). Out of sample the corrected forecast cuts the squared error by '), LK.el('b', { text: pct(OOS.red, 0) }), document.createTextNode('.'));
  }
  async function init() {
    try { ST.D = await fetch('data/learn/ml-ols.json').then((r) => r.json()); } catch (e) { LK.$('#resOLS').textContent = 'Data did not load.'; return; }
    const D = ST.D;
    byMonth = D.months.map(() => []);
    D.panel.m.forEach((k, i) => byMonth[k].push(i));
    ST.k = Math.max(0, D.months.indexOf('2024-01'));
    regressAll(); outOfSample(); hero();
    LK.onVisible(LK.$('#ols'), () => {
      prepDnb();
      ST.dnbK = ST.k;
      const firstSeen = new Map();
      D.panel.m.forEach((k, i) => { const b = D.panel.b[i]; if (!firstSeen.has(b)) firstSeen.set(b, k); });
      heatOrder = Array.from(firstSeen.keys()).sort((a, b) => firstSeen.get(a) - firstSeen.get(b) || D.banks[a].name.localeCompare(D.banks[b].name));
      const mr = LK.$('#olsMonth'); mr.max = REG.length - 1; mr.value = ST.k; LK.$('#olsMonthV').textContent = D.months[ST.k];
      mr.addEventListener('input', () => { stop(); setMonth(+mr.value); });
      LK.$('#olsPlay').addEventListener('click', play);
      const lr = LK.$('#olsL');
      let lt = 0;
      lr.addEventListener('input', () => { ST.L = +lr.value; LK.$('#olsLV').textContent = ST.L; clearTimeout(lt); lt = setTimeout(() => { outOfSample(); renderTest(); }, 80); });
      seg();
      LK.responsive(LK.$('#olsDnb'), () => renderDnb(LK.$('#olsDnb')));
      LK.responsive(LK.$('#olsHeat'), () => renderHeat(LK.$('#olsHeat')));
      F.sc = LK.responsive(LK.$('#olsScatter'), () => renderScatter(LK.$('#olsScatter')));
      F.sl = LK.responsive(LK.$('#olsSlope'), () => renderSlope(LK.$('#olsSlope')));
      renderT1(); renderRob();
      LK.responsive(LK.$('#olsYears'), () => renderTest());
    });
  }
  window.LearnOLS = { state: () => ST, reg: () => REG, oos: () => OOS, table1 };
  document.addEventListener('DOMContentLoaded', init);
})();
