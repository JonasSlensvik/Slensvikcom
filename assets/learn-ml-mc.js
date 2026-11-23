/* ═══ learn-ml · chapter 1 · Monte Carlo credit losses ═══════════════════════════════════════════════════════
   Data: data/learn/ml-mc.json (16 IRB banks' CR6 PD buckets, 31 Dec 2025; the workbook's 5,000 frozen draws).
   Model = the course workbook's '1 MC Setup' / '1 MC Simulation' sheets: Basel asset correlation per segment, Vasicek
   conditional PD, households on factor Z_h and everyone else on Z_c = ρ·Z_h + √(1−ρ²)·Z₂, losses summed per bucket.
   Colour roles: simulated = ice, closed-form formula = amber, the tail = red, reported/bank figures = grey.        */
(function () {
  'use strict';
  const ICE = '#4fc3f7', AMBER = '#f5a623', RED = '#f06060', GREY = '#8a93a6', ICE_SOFT = '#9fdcf9', TXT = '#a4adbf';
  const SHORT = { 'SpareBank 1 Sør-Norge': 'SB1 Sør-Norge', 'SpareBank 1 SMN': 'SB1 SMN', 'SpareBank 1 Østlandet': 'SB1 Østlandet',
                  'SpareBank 1 Nord-Norge': 'SB1 Nord-Norge', 'SpareBank 1 Boligkreditt': 'SB1 Boligkreditt',
                  'Länsförsäkringar Bank': 'Länsförsäkringar', 'Sparebanken Møre': 'Sparebanken Møre' };
  const SEG = ['Mortgages', 'Other retail', 'Corporates', 'Specialised lending', 'Institutions', 'Public sector'];
  const CONFS = [0.95, 0.99, 0.995, 0.999];
  const ST = { D: null, bank: 0, mode: 'frozen', years: 5000, rho: 1, pdm: 1, lgdm: 1, conf: 0.999, z: 0, seed: 1,
               book: null, sim: null, shown: 0, raf: 0, playing: false };
  let F = {};                       // figure handles (redraw functions)

  // ── the model ──────────────────────────────────────────────────────────────────────────────────────────────
  function buildBook() {
    const q999 = LK.normInv(0.999), qc = LK.normInv(ST.conf);
    const rows = ST.D.rows.filter((r) => r[0] === ST.bank).map((r) => {
      const [, s, bucket, ead, pd, lgd, m, obl, rwea, elRep, der, appr] = r;
      const pdU = Math.min(pd * ST.pdm, 0.999), lgdU = Math.min(lgd * ST.lgdm, 1), hh = s < 2;
      let R;
      if (s === 0) R = 0.15;
      else if (s === 1) { const f = (1 - Math.exp(-35 * pdU)) / (1 - Math.exp(-35)); R = 0.03 * f + 0.16 * (1 - f); }
      else { const f = (1 - Math.exp(-50 * pdU)) / (1 - Math.exp(-50)); R = 0.12 * f + 0.24 * (1 - f); }
      const sR = Math.sqrt(R), s1 = Math.sqrt(1 - R), inv = LK.normInv(pdU);
      let ma = 1;
      if (!hh) {
        const bb = Math.pow(0.11852 - 0.05478 * Math.log(pdU), 2), M = LK.clamp(m > 0 ? m : 2.5, 1, 5);
        ma = (1 + (M - 2.5) * bb) / (1 - 1.5 * bb);
      }
      const condC = LK.normCdf((inv + sR * qc) / s1), cond999 = LK.normCdf((inv + sR * q999) / s1);
      const K = ead * lgdU * (cond999 - pdU) * ma;
      return { s, hh, bucket, ead, pd, lgd, pdU, lgdU, m, obl, R, sR, s1, inv, ma, el: ead * pdU * lgdU,
               ul: ead * lgdU * (condC - pdU), K, rwa: 12.5 * K, rwea, elRep, der, appr };
    });
    const seg = SEG.map((name, s) => {
      const rs = rows.filter((r) => r.s === s), ead = d3.sum(rs, (r) => r.ead);
      const w = (f) => ead > 0 ? d3.sum(rs, (r) => r.ead * f(r)) / ead : 0;
      return { name, s, n: rs.length, ead, pd: w((r) => r.pdU), lgd: w((r) => r.lgdU), R: w((r) => r.R), el: d3.sum(rs, (r) => r.el),
               ul: d3.sum(rs, (r) => r.ul), K: d3.sum(rs, (r) => r.K), rwa: d3.sum(rs, (r) => r.rwa), rwea: d3.sum(rs, (r) => r.rwea) };
    });
    const tot = { ead: d3.sum(rows, (r) => r.ead), el: d3.sum(rows, (r) => r.el), ul: d3.sum(rows, (r) => r.ul), K: d3.sum(rows, (r) => r.K),
                  rwa: d3.sum(rows, (r) => r.rwa), rwea: d3.sum(rows, (r) => r.rwea) };
    tot.pd = d3.sum(rows, (r) => r.ead * r.pdU) / tot.ead;
    tot.lgd = d3.sum(rows, (r) => r.ead * r.lgdU) / tot.ead;
    ST.book = { rows, seg, tot, bank: ST.D.banks[ST.bank] };
  }
  // loss of the whole book in a year with households' economy zh and corporates' zc (one-factor: zh = zc)
  function lossAt(zh, zc) {
    let L = 0;
    for (const r of ST.book.rows) L += r.ead * r.lgdU * LK.normCdf((r.inv - r.sR * (r.hh ? zh : zc)) / r.s1);
    return L;
  }
  function lossQuantile(q) {                       // closed form, one common factor
    const z = LK.normInv(1 - q);
    return lossAt(z, z);
  }
  function simulate() {
    const N = ST.mode === 'frozen' ? 5000 : ST.years;
    const rows = ST.book.rows, nb = rows.length;
    const A = Float64Array.from(rows, (r) => r.ead * r.lgdU), INV = Float64Array.from(rows, (r) => r.inv);
    const SR = Float64Array.from(rows, (r) => r.sR), S1 = Float64Array.from(rows, (r) => r.s1);
    const HH = Uint8Array.from(rows, (r) => (r.hh ? 1 : 0)), SG = Uint8Array.from(rows, (r) => r.s);
    const rng = LK.rng(ST.seed), fr = ST.D.frozen;
    const u1 = new Float64Array(N), u2 = new Float64Array(N), zh = new Float64Array(N), zc = new Float64Array(N), loss = new Float64Array(N);
    const seg = SEG.map(() => new Float64Array(N));
    const rho = ST.rho, rr = Math.sqrt(Math.max(0, 1 - rho * rho));
    for (let i = 0; i < N; i++) {
      u1[i] = ST.mode === 'frozen' ? fr.u1[i] : rng();
      u2[i] = ST.mode === 'frozen' ? fr.u2[i] : rng();
      const a = LK.normInv(u1[i]), c = rho * a + rr * LK.normInv(u2[i]);
      zh[i] = a; zc[i] = c;
      let L = 0;
      for (let j = 0; j < nb; j++) {
        const l = A[j] * LK.normCdf((INV[j] - SR[j] * (HH[j] ? a : c)) / S1[j]);
        L += l; seg[SG[j]][i] += l;
      }
      loss[i] = L;
    }
    const sorted = Float64Array.from(loss).sort();
    const mean = d3.mean(loss), sd = d3.deviation(loss);
    const varC = LK.percentile(sorted, ST.conf);
    let esS = 0, esN = 0;
    for (const v of loss) if (v >= varC) { esS += v; esN++; }
    // running mean (every draw) and running VaR at checkpoints
    const run = new Float64Array(N);
    let cum = 0;
    for (let i = 0; i < N; i++) { cum += loss[i]; run[i] = cum / (i + 1); }
    const nCk = N > 20000 ? 50 : 100, runVar = [];
    for (let k = 1; k <= nCk; k++) {
      const n = Math.max(20, Math.round(N * k / nCk));
      const sub = Float64Array.from(loss.subarray(0, n)).sort();
      runVar.push([n, LK.percentile(sub, ST.conf)]);
    }
    const tail = SEG.map((_, s) => {
      let t = 0, n = 0;
      for (let i = 0; i < N; i++) if (loss[i] >= varC) { t += seg[s][i]; n++; }
      return n ? t / n : 0;
    });
    ST.sim = { N, u1, u2, zh, zc, loss, seg, sorted, mean, sd, varC, es: esN ? esS / esN : varC, run, runVar, tail,
               worst: sorted[N - 1] };
  }

  // ── small helpers ──────────────────────────────────────────────────────────────────────────────────────────
  const cur = () => ST.book.bank.currency;
  const money = (m) => cur() + ' ' + LK.fmt.compact(m);
  function kpi(label, value, sub, hl) {
    return LK.el('div', { class: 'kpi-t' + (hl ? ' hl' : '') }, LK.el('div', { class: 'l', text: label }),
      LK.el('div', { class: 'v', text: value }), LK.el('div', { class: 's', text: sub || '' }));
  }
  function frame(el, h, m) {                      // svg + inner g with margins; returns geometry
    const W = el.clientWidth, H = h || el.clientHeight || 300;
    const svg = LK.svg(el, W, H);
    const g = svg.append('g').attr('transform', `translate(${m.l},${m.t})`);
    return { svg, g, W, H, w: W - m.l - m.r, h: H - m.t - m.b, m };
  }
  function axisTitle(g, x, y, text, anchor = 'start', rot = 0) {
    g.append('text').attr('x', x).attr('y', y).attr('fill', '#7b8497').attr('font-size', 9.5).attr('text-anchor', anchor)
      .attr('transform', rot ? `rotate(${rot},${x},${y})` : null).text(text);
  }
  function seg(el, items, onPick, active) {
    el.replaceChildren(...items.map((it) => LK.el('button', { type: 'button', class: it.value === active ? 'on' : '', disabled: it.disabled || null,
      text: it.label, onclick: () => { onPick(it.value); } })));
  }

  // ── step 1: the book ───────────────────────────────────────────────────────────────────────────────────────
  function renderBankChips() {
    const box = LK.$('#mcBanks');
    const kids = [];
    let last = null;
    ST.D.banks.forEach((b, i) => {
      if (last && b.country !== last) kids.push(LK.el('span', { class: 'sep' }));
      last = b.country;
      kids.push(LK.el('button', { type: 'button', class: i === ST.bank ? 'on' : '', title: b.name + ' (' + b.country + ')',
        text: SHORT[b.name] || b.name, onclick: () => { ST.bank = i; stopAnim(); refreshAll(); renderBankChips(); } }));
    });
    box.replaceChildren(...kids);
  }
  function renderBookKpis() {
    const { tot, bank } = ST.book;
    LK.$('#mcKpis').replaceChildren(
      kpi('IRB exposure (performing)', money(tot.ead), bank.name + ' · ' + ST.book.rows.length + ' PD buckets'),
      kpi('Expected loss a year', money(tot.el), LK.fmt.pct(tot.el / tot.ead, 2) + ' of exposure'),
      kpi('Basel capital K', money(tot.K), 'RWEA ' + money(tot.rwa) + ' · 8% of it'),
      kpi('Model ÷ reported RWEA', LK.fmt.num(tot.rwa / tot.rwea, 2), 'reported ' + money(tot.rwea)),
      kpi('CET1 capital (whole bank)', money(bank.cet1), 'CET1 ratio ' + LK.fmt.pct(bank.cet1Ratio, 1)));
  }
  function renderMap(el) {
    const m = { l: 46, r: 14, t: 10, b: 34 };
    const f = frame(el, el.clientHeight, m);
    const rows = ST.book.rows;
    const x = d3.scaleLog().domain([0.0001, 1]).range([0, f.w]).clamp(true);
    const maxL = Math.max(0.6, d3.max(rows, (r) => r.lgdU) * 1.08);
    const y = d3.scaleLinear().domain([0, maxL]).range([f.h, 0]);
    const rMax = Math.min(28, f.w / 22), rs = d3.scaleSqrt().domain([0, d3.max(rows, (r) => r.ead)]).range([1.5, rMax]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`),
      d3.axisBottom(x).tickValues([0.0001, 0.001, 0.01, 0.1, 1]).tickFormat((v) => LK.fmt.pct(v, v < 0.001 ? 2 : v < 0.01 ? 1 : 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(5).tickFormat((v) => LK.fmt.pct(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'PD (log scale) → default rate in the year with economy Z', 'end');
    axisTitle(f.g, 6, 8, 'LGD ↑', 'start');
    const ghost = f.g.append('g'), trail = f.g.append('g'), dots = f.g.append('g');
    const sorted = rows.slice().sort((a, b) => b.ead - a.ead);
    ghost.selectAll('circle').data(sorted).join('circle').attr('cx', (r) => x(r.pdU)).attr('cy', (r) => y(r.lgdU)).attr('r', (r) => rs(r.ead))
      .attr('fill', 'none').attr('stroke', 'rgba(255,255,255,0.10)').attr('stroke-dasharray', '2 3');
    const tl = trail.selectAll('line').data(sorted).join('line').attr('stroke-width', 1);
    const dc = dots.selectAll('circle').data(sorted).join('circle').attr('r', (r) => rs(r.ead))
      .attr('fill', (r) => r.hh ? 'rgba(79,195,247,0.35)' : 'rgba(245,166,35,0.35)')
      .attr('stroke', (r) => r.hh ? ICE : AMBER).attr('stroke-width', 1.3).style('cursor', 'pointer');
    function place(z) {
      const pz = (r) => LK.normCdf((r.inv - r.sR * z) / r.s1);
      dc.attr('cx', (r) => x(pz(r))).attr('cy', (r) => y(r.lgdU));
      tl.attr('x1', (r) => x(r.pdU)).attr('y1', (r) => y(r.lgdU)).attr('x2', (r) => x(pz(r))).attr('y2', (r) => y(r.lgdU))
        .attr('stroke', (r) => r.hh ? 'rgba(79,195,247,0.35)' : 'rgba(245,166,35,0.35)');
    }
    dc.on('pointermove', (ev, r) => {
      const pz = LK.normCdf((r.inv - r.sR * ST.z) / r.s1);
      LK.tip.show(ev, SEG[r.s] + ' · PD bucket ' + r.bucket, [
        { value: money(r.ead), label: 'exposure (EAD)' },
        { value: LK.fmt.pct(r.pdU, 2), label: 'PD' + (r.der ? ' (EL ÷ LGD·EAD)' : '') },
        { value: LK.fmt.pct(pz, 2), label: 'default rate when Z = ' + LK.fmt.num(ST.z, 2), color: r.hh ? ICE : AMBER },
        { value: LK.fmt.pct(r.lgdU, 1), label: 'LGD' },
        { value: LK.fmt.pct(r.rwa / r.ead, 0) + ' / ' + LK.fmt.pct(r.rwea / r.ead, 0), label: 'risk weight: model / reported' },
      ], r.appr + ' · Basel R ' + LK.fmt.pct(r.R, 1));
    }).on('pointerleave', () => LK.tip.hide());
    place(ST.z);
    F.mapPlace = place;
  }
  function renderZRead() {
    const z = ST.z, { tot } = ST.book;
    const L = lossAt(z, z), dr = d3.sum(ST.book.rows, (r) => r.ead * LK.normCdf((r.inv - r.sR * z) / r.s1)) / tot.ead;
    const p = LK.normCdf(z), years = p > 0 ? 1 / p : Infinity;
    const kind = z > 0.5 ? 'a good year' : Math.abs(z) < 0.005 ? 'the median year' : z > -0.5 ? 'an ordinary year' : years < 1000 ? 'a 1-in-' + LK.fmt.num(years, 0) + ' year'
      : 'a 1-in-' + LK.fmt.num(years, 0) + ' year (beyond Basel’s 99.9%)';
    const box = LK.$('#mcZread');
    box.replaceChildren(
      document.createTextNode('Z = ' + LK.fmt.num(z, 2) + ', ' + kind + ': '),
      LK.el('b', { text: LK.fmt.pct(dr, 2) }), document.createTextNode(' of the book defaults (the average over all years is ' + LK.fmt.pct(tot.pd, 2) +
        ', pulled up by the bad ones), a loss of '),
      LK.el('b', { text: money(L) }), document.createTextNode(' or ' + LK.fmt.pct(L / tot.ead, 2) + ' of exposure.'));
    LK.$('#mcZv').textContent = LK.fmt.num(z, 2);
  }
  function hbars(el, groups, series, opts = {}) {     // grouped horizontal bars: groups [{label, vals: [..]}], series [{label, color}]
    const lab = opts.labelW || 146, m = { l: lab, r: opts.r || 64, t: 6, b: 24 };
    const bh = Math.min(12, 22 / series.length), gap = 3, rowH = series.length * (bh + gap) + 12;
    const H = m.t + m.b + groups.length * rowH;
    el.style.height = H + 'px';
    const f = frame(el, H, m);
    const max = d3.max(groups, (g) => d3.max(g.vals)) || 1;
    const x = d3.scaleLinear().domain([0, max * 1.04]).range([0, f.w]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${groups.length * rowH})`),
      d3.axisBottom(x).ticks(Math.max(2, Math.floor(f.w / 90))).tickFormat(opts.tick || ((v) => LK.fmt.compact(v))), { grid: 1, gridLen: -groups.length * rowH, horizontal: false });
    groups.forEach((g, gi) => {
      const y0 = gi * rowH + 4;
      f.g.append('text').attr('x', -10).attr('y', y0 + (series.length * (bh + gap)) / 2 + 3).attr('text-anchor', 'end')
        .attr('fill', TXT).attr('font-size', 10).text(g.label);
      series.forEach((s, si) => {
        const v = g.vals[si] || 0, yy = y0 + si * (bh + gap);
        f.g.append('path').attr('d', roundedBar(0, yy, Math.max(0.5, x(v)), bh, 3)).attr('fill', s.color)
          .on('pointermove', (ev) => LK.tip.show(ev, g.label, series.map((ss, k) => ({ color: ss.color, value: (opts.fmt || ((vv) => LK.fmt.compact(vv)))(g.vals[k] || 0), label: ss.label })), g.note))
          .on('pointerleave', () => LK.tip.hide());
      });
      if (g.right) f.g.append('text').attr('x', f.w + 8).attr('y', y0 + (series.length * (bh + gap)) / 2 + 3).attr('fill', '#e8eef7')
        .attr('font-size', 10.5).text(g.right);
    });
  }
  function roundedBar(x, y, w, h, r) {                // square at the baseline, 3px round at the data end
    r = Math.min(r, w, h / 2);
    return `M${x},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h - r}Q${x + w},${y + h} ${x + w - r},${y + h}H${x}Z`;
  }
  function renderRwa(el) {
    const groups = ST.book.seg.filter((s) => s.ead > 0).map((s) => ({ label: s.name, vals: [s.rwa, s.rwea],
      right: '× ' + LK.fmt.num(s.rwa / s.rwea, 2), note: 'model ÷ reported ' + LK.fmt.num(s.rwa / s.rwea, 3) }));
    hbars(el, groups, [{ label: 'model (Basel formula)', color: AMBER }, { label: 'reported by the bank', color: GREY }], { r: 56 });
  }
  function renderSegTable() {
    const { seg, tot } = ST.book, f = LK.fmt;
    const head = ['Segment', 'EAD', 'PD', 'LGD', 'R', 'EL', 'K', 'RWEA model', 'RWEA reported', 'Model ÷ rep.'];
    const t = LK.el('table', { class: 'lk-table' });
    t.append(LK.el('thead', null, LK.el('tr', null, head.map((h, i) => LK.el('th', { class: i ? 'r' : '', text: h })))));
    const tb = LK.el('tbody');
    const row = (s, hl) => LK.el('tr', { class: hl ? 'hl' : '' }, [s.name, f.num(s.ead, 0), f.pct(s.pd, 2), f.pct(s.lgd, 1), s.R != null ? f.pct(s.R, 1) : '',
      f.num(s.el, 0), f.num(s.K, 0), f.num(s.rwa, 0), f.num(s.rwea, 0), f.num(s.rwa / s.rwea, 2)].map((v, i) => LK.el('td', { class: i ? 'r' : '', text: v })));
    seg.filter((s) => s.ead > 0).forEach((s) => tb.append(row(s)));
    tb.append(row({ name: 'Total IRB book', ead: tot.ead, pd: tot.pd, lgd: tot.lgd, R: null, el: tot.el, K: tot.K, rwa: tot.rwa, rwea: tot.rwea }, true));
    t.append(tb);
    LK.$('#mcSegTable').replaceChildren(t);
  }

  // ── step 2: the simulation figures (canvas points under svg axes) ──────────────────────────────────────────
  function layered(el) {
    el.replaceChildren();
    const W = el.clientWidth, H = el.clientHeight, dpr = Math.min(window.devicePixelRatio || 1, 2);
    const cv = LK.el('canvas', { class: 'layer' });
    cv.width = Math.round(W * dpr); cv.height = Math.round(H * dpr);
    cv.style.width = W + 'px'; cv.style.height = H + 'px';
    el.append(cv);
    const ctx = cv.getContext('2d'); ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const svg = d3.select(el).append('svg').attr('class', 'layer').attr('width', W).attr('height', H).attr('font-family', 'IBM Plex Mono, monospace');
    return { ctx, svg, W, H };
  }
  function buildUZ() {
    const el = LK.$('#mcUZ'), L = layered(el), m = { l: 44, r: 10, t: 8, b: 56 };
    const w = L.W - m.l - m.r, h = L.H - m.t - m.b;
    const x = d3.scaleLinear().domain([0, 1]).range([m.l, m.l + w]), y = d3.scaleLinear().domain([-4, 4]).range([m.t + h, m.t]);
    const g = L.svg.append('g');
    LK.axis(g.append('g').attr('transform', `translate(0,${m.t + h})`), d3.axisBottom(x).ticks(5));
    LK.axis(g.append('g').attr('transform', `translate(${m.l},0)`), d3.axisLeft(y).ticks(8), { grid: 1, gridLen: w });
    axisTitle(g, m.l + w, m.t + h + 26, 'U, uniform (0–1)', 'end');
    axisTitle(g, m.l - 36, m.t - 0, 'Z', 'start');
    const curve = d3.range(0.002, 0.999, 0.002).map((u) => [x(u), y(LK.normInv(u))]);
    g.append('path').attr('d', d3.line()(curve)).attr('fill', 'none').attr('stroke', AMBER).attr('stroke-width', 2);
    g.append('text').attr('x', x(0.86)).attr('y', y(LK.normInv(0.86)) - 8).attr('fill', TXT).attr('font-size', 10).text('Z = Φ⁻¹(U)');
    const hl = g.append('g');
    // marginal histograms: U along the bottom band (flat), Z along the left band (bell)
    const ub = new Uint32Array(25), zb = new Uint32Array(32);
    const bandY = m.t + h + 34;
    function draw(n0, n1, last) {
      const S = ST.sim;
      L.ctx.fillStyle = 'rgba(79,195,247,0.55)';
      for (let i = n0; i < n1; i++) {
        ub[Math.min(24, Math.floor(S.u1[i] * 25))]++;
        const zi = Math.floor((S.zh[i] + 4) / 0.25);
        if (zi >= 0 && zi < 32) zb[zi]++;
      }
      // redraw the marginals
      L.ctx.clearRect(0, m.t + h + 30, L.W, L.H);
      L.ctx.clearRect(0, 0, m.l - 2, L.H);
      const um = Math.max(...ub), zm = Math.max(...zb);
      for (let k = 0; k < 25; k++) {
        const hh = um ? ub[k] / um * 16 : 0;
        L.ctx.fillStyle = 'rgba(79,195,247,0.65)';
        L.ctx.fillRect(x(k / 25) + 1, bandY + 16 - hh, w / 25 - 2, hh);
      }
      for (let k = 0; k < 32; k++) {
        const ww = zm ? zb[k] / zm * 30 : 0, y0 = y(-4 + (k + 1) * 0.25);
        L.ctx.fillStyle = 'rgba(79,195,247,0.65)';
        L.ctx.fillRect(m.l - 4 - ww, y0 + 1, ww, Math.abs(y(0.25) - y(0)) - 2);
      }
      hl.selectAll('*').remove();
      if (last != null && last < S.N) {
        const u = S.u1[last], z = S.zh[last];
        hl.append('path').attr('d', `M${x(u)},${bandY}V${y(z)}H${m.l}`).attr('fill', 'none').attr('stroke', '#e8eef7').attr('stroke-width', 1).attr('opacity', 0.7);
        hl.append('circle').attr('cx', x(u)).attr('cy', y(z)).attr('r', 4.5).attr('fill', '#e8eef7').attr('stroke', '#0b0f17').attr('stroke-width', 2);
        hl.append('text').attr('x', x(u) + (u > 0.6 ? -8 : 8)).attr('y', y(z) - 8).attr('text-anchor', u > 0.6 ? 'end' : 'start')
          .attr('fill', '#e8eef7').attr('font-size', 10).text(`U = ${u.toFixed(3)} → Z = ${z.toFixed(2)}`);
      }
    }
    function reset() { ub.fill(0); zb.fill(0); L.ctx.clearRect(0, 0, L.W, L.H); }
    return { draw, reset };
  }
  function buildZL() {
    const el = LK.$('#mcZL'), L = layered(el), m = { l: 50, r: 10, t: 8, b: 34 };
    const w = L.W - m.l - m.r, h = L.H - m.t - m.b, S = ST.sim, ead = ST.book.tot.ead;
    const yMax = Math.max(LK.percentile(S.sorted, 0.9995), lossAt(-3.6, -3.6)) / ead * 1.08;
    const x = d3.scaleLinear().domain([-4, 4]).range([m.l, m.l + w]), y = d3.scaleLinear().domain([0, yMax]).range([m.t + h, m.t]);
    const g = L.svg.append('g');
    LK.axis(g.append('g').attr('transform', `translate(0,${m.t + h})`), d3.axisBottom(x).ticks(8));
    LK.axis(g.append('g').attr('transform', `translate(${m.l},0)`), d3.axisLeft(y).ticks(5).tickFormat((v) => LK.fmt.pct(v, 1)), { grid: 1, gridLen: w });
    axisTitle(g, m.l + w, m.t + h + 29, 'Z households (−3.1 = 1-in-1000 bad year)', 'end');
    axisTitle(g, m.l - 42, m.t - 0, 'loss, % of book', 'start');
    const pts = d3.range(-4, 4.001, 0.05).map((z) => [x(z), y(lossAt(z, z) / ead)]);
    g.append('path').attr('d', d3.line()(pts)).attr('fill', 'none').attr('stroke', AMBER).attr('stroke-width', 2);
    g.append('text').attr('x', x(-3.85)).attr('y', y(lossAt(-3.85, -3.85) / ead) + 14).attr('fill', TXT).attr('font-size', 10)
      .text(ST.rho < 1 ? 'one-factor formula' : 'formula');
    const hl = g.append('g');
    function draw(n0, n1, last) {
      L.ctx.fillStyle = 'rgba(79,195,247,0.45)';
      for (let i = n0; i < n1; i++) {
        L.ctx.beginPath(); L.ctx.arc(x(S.zh[i]), y(Math.min(yMax, S.loss[i] / ead)), 1.6, 0, 6.283); L.ctx.fill();
      }
      hl.selectAll('*').remove();
      if (last != null && last < S.N) {
        hl.append('circle').attr('cx', x(S.zh[last])).attr('cy', y(Math.min(yMax, S.loss[last] / ead))).attr('r', 4.5).attr('fill', '#e8eef7')
          .attr('stroke', '#0b0f17').attr('stroke-width', 2);
      }
    }
    function reset() { L.ctx.clearRect(0, 0, L.W, L.H); }
    return { draw, reset };
  }
  function buildHist() {
    const el = LK.$('#mcHist'), m = { l: 42, r: 12, t: 22, b: 34 };
    const f = frame(el, el.clientHeight, m), S = ST.sim, ead = ST.book.tot.ead;
    const hi = Math.max(LK.percentile(S.sorted, 0.999), S.varC) / ead * 1.2, nb = 40;
    const x = d3.scaleLinear().domain([0, hi]).range([0, f.w]);
    const counts = new Uint32Array(nb + 1);
    const yMax0 = (() => { const c = new Uint32Array(nb + 1); for (const v of S.loss) c[Math.min(nb, Math.floor(v / ead / hi * nb))]++; return d3.max(c); })();
    const y = d3.scaleLinear().domain([0, yMax0 * 1.05]).range([f.h, 0]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(5).tickFormat((v) => LK.fmt.pct(v, 1)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(4).tickFormat((v) => LK.fmt.num(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'loss in the year, % of book', 'end');
    const bars = f.g.append('g');
    const bw = f.w / nb;
    const marks = f.g.append('g');
    function markers(showVar) {
      marks.selectAll('*').remove();
      const elx = x(S.mean / ead), vx = x(Math.min(hi, S.varC / ead));
      marks.append('line').attr('x1', elx).attr('x2', elx).attr('y1', -14).attr('y2', f.h).attr('stroke', AMBER).attr('stroke-width', 1.5);
      marks.append('text').attr('x', elx + 4).attr('y', -6).attr('fill', TXT).attr('font-size', 10).text('average ' + LK.fmt.pct(S.mean / ead, 2));
      if (showVar) {
        marks.append('line').attr('x1', vx).attr('x2', vx).attr('y1', -14).attr('y2', f.h).attr('stroke', RED).attr('stroke-width', 1.5);
        marks.append('text').attr('x', vx - 4).attr('y', -6).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 10)
          .text(LK.fmt.pct(ST.conf, 1) + ': ' + LK.fmt.pct(S.varC / ead, 2));
      }
    }
    function draw(n0, n1, last, done) {
      for (let i = n0; i < n1; i++) counts[Math.min(nb, Math.floor(S.loss[i] / ead / hi * nb))]++;
      bars.selectAll('path').data(Array.from(counts, (c, k) => ({ c, k }))).join('path')
        .attr('d', ({ c, k }) => {
          const top = y(c), x0 = k * bw + 1, x1 = (k + 1) * bw - 1, r = Math.min(2, (x1 - x0) / 2, f.h - top);
          return f.h - top <= 0 ? '' : `M${x0},${f.h}V${top + r}Q${x0},${top} ${x0 + r},${top}H${x1 - r}Q${x1},${top} ${x1},${top + r}V${f.h}Z`;
        })
        .attr('fill', ({ k }) => (k === nb ? RED : (k + 1) * hi / nb > S.varC / ead ? 'rgba(240,96,96,0.85)' : ICE))
        .on('pointermove', (ev, { c, k }) => {
          LK.tip.show(ev, k === nb ? 'beyond ' + LK.fmt.pct(hi, 2) : LK.fmt.pct(k * hi / nb, 2) + ' – ' + LK.fmt.pct((k + 1) * hi / nb, 2),
            [{ value: LK.fmt.num(c, 0), label: c === 1 ? 'year' : 'years' }]);
        }).on('pointerleave', () => LK.tip.hide());
      markers(done);
    }
    function reset() { counts.fill(0); bars.selectAll('*').remove(); marks.selectAll('*').remove(); }
    return { draw, reset };
  }
  function buildConv() {
    const S = ST.sim;
    const elA = LK.$('#mcConvEL'), elB = LK.$('#mcConvVaR'), m = { l: 50, r: 8, t: 10, b: 28 };
    const fa = frame(elA, elA.clientHeight, m), fb = frame(elB, elB.clientHeight, m);
    const xa = d3.scaleLinear().domain([0, S.N]).range([0, fa.w]), xb = d3.scaleLinear().domain([0, S.N]).range([0, fb.w]);
    const elF = ST.book.tot.el, varF = lossQuantile(ST.conf);
    const ya = d3.scaleLinear().domain([Math.min(elF * 0.7, d3.min(S.run.subarray(Math.min(30, S.N - 1)))), Math.max(elF * 1.3, d3.max(S.run.subarray(Math.min(30, S.N - 1))))]).range([fa.h, 0]);
    const yb = d3.scaleLinear().domain([Math.min(varF * 0.6, d3.min(S.runVar, (d) => d[1])), Math.max(varF * 1.3, d3.max(S.runVar, (d) => d[1]))]).range([fb.h, 0]);
    for (const [f, x, y, title] of [[fa, xa, ya, 'average loss so far'], [fb, xb, yb, LK.fmt.pct(ST.conf, 1) + ' loss so far']]) {
      LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(4).tickFormat((v) => LK.fmt.num(v, 0)));
      LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(4).tickFormat((v) => LK.fmt.compact(v)), { grid: 1, gridLen: f.w });
      axisTitle(f.g, 0, -2, title, 'start');
    }
    fa.g.append('line').attr('x1', 0).attr('x2', fa.w).attr('y1', ya(elF)).attr('y2', ya(elF)).attr('stroke', AMBER).attr('stroke-width', 1.5);
    fb.g.append('line').attr('x1', 0).attr('x2', fb.w).attr('y1', yb(varF)).attr('y2', yb(varF)).attr('stroke', AMBER).attr('stroke-width', 1.5);
    const pa = fa.g.append('path').attr('fill', 'none').attr('stroke', ICE).attr('stroke-width', 2);
    const pb = fb.g.append('path').attr('fill', 'none').attr('stroke', ICE).attr('stroke-width', 2);
    function draw(n) {
      const step = Math.max(1, Math.floor(n / 600)), ptsA = [];
      for (let i = 0; i < n; i += step) ptsA.push([xa(i + 1), ya(S.run[i])]);
      if (n) ptsA.push([xa(n), ya(S.run[n - 1])]);
      pa.attr('d', ptsA.length > 1 ? d3.line()(ptsA) : null);
      const ptsB = S.runVar.filter((d) => d[0] <= n).map((d) => [xb(d[0]), yb(d[1])]);
      pb.attr('d', ptsB.length > 1 ? d3.line()(ptsB) : null);
    }
    LK.legend('#mcConvLeg', [{ label: 'simulated', color: ICE }, { label: 'formula', color: AMBER }]);
    return { draw };
  }
  function buildSim() {
    F.uz = buildUZ(); F.zl = buildZL(); F.hist = buildHist(); F.conv = buildConv();
  }
  function showUpTo(n, last) {
    const n0 = ST.shown;
    if (n < n0) { F.uz.reset(); F.zl.reset(); F.hist.reset(); ST.shown = 0; return showUpTo(n, last); }
    const done = n >= ST.sim.N;
    F.uz.draw(n0, n, last); F.zl.draw(n0, n, last); F.hist.draw(n0, n, last, done); F.conv.draw(n);
    ST.shown = n;
    LK.$('#mcCount').replaceChildren(document.createTextNode(LK.fmt.num(n, 0)), LK.el('small', { text: 'of ' + LK.fmt.num(ST.sim.N, 0) + ' years' }));
    const S = ST.sim, ead = ST.book.tot.ead;
    if (n > 0) {
      const lastL = S.loss[Math.min(n, S.N) - 1];
      LK.$('#mcSimRead').replaceChildren(document.createTextNode('Latest year: Z = ' + LK.fmt.num(S.zh[Math.min(n, S.N) - 1], 2) + ', loss '),
        LK.el('b', { text: money(lastL) }), document.createTextNode(' (' + LK.fmt.pct(lastL / ead, 2) + '). Average so far '),
        LK.el('b', { text: money(S.run[n - 1]) }), document.createTextNode('.'));
    }
  }
  function stopAnim() { if (ST.raf) cancelAnimationFrame(ST.raf); ST.raf = 0; ST.playing = false; LK.$('#mcPlay').textContent = '▶ Play'; }
  function play() {
    if (ST.playing) { stopAnim(); return; }
    if (ST.shown >= ST.sim.N) { F.uz.reset(); F.zl.reset(); F.hist.reset(); ST.shown = 0; }
    ST.playing = true; LK.$('#mcPlay').textContent = '❚❚ Pause';
    const N = ST.sim.N, start = ST.shown, t0 = performance.now();
    const sched = LK.schedule(N - start, { slow: 15, slowSec: 1.8, fastSec: 5 });   // single draws you can follow, then a sprint
    const tick = () => {
      const n = Math.min(N, start + sched((performance.now() - t0) / 1000));
      if (n !== ST.shown) showUpTo(n, n - 1);
      if (n >= N) { stopAnim(); renderResults(); return; }
      ST.raf = requestAnimationFrame(tick);
    };
    ST.raf = requestAnimationFrame(tick);
  }

  // ── step 3: results ────────────────────────────────────────────────────────────────────────────────────────
  function renderResults() {
    const S = ST.sim, { tot, bank } = ST.book, f = LK.fmt;
    const varF = lossQuantile(ST.conf), ulF = tot.ul, rp = 1 / (1 - ST.conf);
    const ul = S.varC - S.mean;
    LK.$('#mcRes').replaceChildren(
      kpi('Expected loss · simulated', money(S.mean), 'formula ' + money(tot.el) + ' · ' + f.pct(S.mean / tot.ead, 2) + ' of book'),
      kpi('1-in-' + f.num(rp, 0) + ' year loss', money(S.varC), 'formula ' + money(varF) + ' · ' + f.pct(S.varC / tot.ead, 2) + ' of book', true),
      kpi('Expected shortfall', money(S.es), 'average loss in the worst ' + f.num(Math.round(S.N * (1 - ST.conf)), 0) + ' years'),
      kpi('Unexpected loss', money(ul), 'formula ' + money(ulF) + ' · VaR − EL'),
      kpi('Basel capital K', money(tot.K), 'with the maturity adjustment'),
      kpi('Reported RWEA × 8%', money(tot.rwea * 0.08), 'the Pillar 1 minimum for this book'),
      kpi('CET1 capital', money(bank.cet1), 'unexpected loss = ' + f.pct(ul / bank.cet1, 0) + ' of it'));
    renderQ(LK.$('#mcQ'));
    renderCap(LK.$('#mcCap'));
    renderTail(LK.$('#mcTail'));
    renderNTable();
    // hero card
    const r = LK.$('#resMC');
    if (r) r.replaceChildren(document.createTextNode(SHORT[bank.name] || bank.name), document.createTextNode(': a 1-in-' + f.num(rp, 0) + ' year costs '),
      LK.el('b', { text: money(S.varC) }), document.createTextNode(' against ' + money(S.mean) + ' in an average year.'));
  }
  function renderQ(el) {
    const m = { l: 56, r: 26, t: 10, b: 34 }, f = frame(el, el.clientHeight, m), S = ST.sim;
    const Ns = [2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000];
    const x = d3.scaleLog().domain([2, 10000]).range([0, f.w]);
    const form = d3.range(Math.log10(2), 4.0001, 0.02).map((l) => Math.pow(10, l)).map((N) => [N, lossQuantile(1 - 1 / N)]);
    const mc = Ns.filter((N) => N <= S.N / 5 && N <= 10000).map((N) => [N, LK.percentile(S.sorted, 1 - 1 / N)]);
    const y = d3.scaleLinear().domain([0, d3.max([...form, ...mc], (d) => d[1]) * 1.06]).range([f.h, 0]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).tickValues([2, 10, 100, 1000, 10000]).tickFormat((v) => LK.fmt.num(v, 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(5).tickFormat((v) => LK.fmt.compact(v)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'once in N years (log scale)', 'end');
    f.g.append('path').attr('d', d3.line().x((d) => x(d[0])).y((d) => y(d[1]))(form)).attr('fill', 'none').attr('stroke', AMBER).attr('stroke-width', 2);
    const cx = x(1 / (1 - ST.conf));
    f.g.append('line').attr('x1', cx).attr('x2', cx).attr('y1', 0).attr('y2', f.h).attr('stroke', 'rgba(240,96,96,0.5)').attr('stroke-width', 1);
    f.g.append('text').attr('x', cx - 4).attr('y', 10).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 10).text(LK.fmt.pct(ST.conf, 1));
    f.g.selectAll('circle').data(mc).join('circle').attr('cx', (d) => x(d[0])).attr('cy', (d) => y(d[1])).attr('r', 4.5)
      .attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2)
      .on('pointermove', (ev, d) => LK.tip.show(ev, '1-in-' + LK.fmt.num(d[0], 0) + ' year', [
        { color: ICE, dot: true, value: money(d[1]), label: 'simulated' }, { color: AMBER, value: money(lossQuantile(1 - 1 / d[0])), label: 'formula' }]))
      .on('pointerleave', () => LK.tip.hide());
    LK.legend('#mcQLeg', [{ label: 'simulated (needs ≥ 5 years beyond the point)', color: ICE, kind: 'dot' }, { label: 'formula, one factor', color: AMBER }]);
  }
  function renderCap(el) {
    const S = ST.sim, { tot, bank } = ST.book;
    const items = [{ label: 'Expected loss', v: S.mean, c: ICE }, { label: 'Unexpected loss', v: S.varC - S.mean, c: ICE },
      { label: 'Basel capital K', v: tot.K, c: AMBER }, { label: 'Reported RWEA × 8%', v: tot.rwea * 0.08, c: GREY },
      { label: 'CET1 capital', v: bank.cet1, c: GREY }];
    const m = { l: 128, r: 70, t: 6, b: 24 }, bh = 18, gap = 14, H = m.t + m.b + items.length * (bh + gap);
    el.style.height = H + 'px';
    const f = frame(el, H, m);
    const x = d3.scaleLinear().domain([0, d3.max(items, (d) => d.v) * 1.02]).range([0, f.w]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${items.length * (bh + gap)})`), d3.axisBottom(x).ticks(Math.max(2, Math.floor(f.w / 95))).tickFormat((v) => LK.fmt.compact(v)),
      { grid: 1, gridLen: -items.length * (bh + gap), horizontal: false });
    items.forEach((it, i) => {
      const yy = i * (bh + gap) + 4;
      f.g.append('text').attr('x', -10).attr('y', yy + bh / 2 + 3.5).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', 10.5).text(it.label);
      f.g.append('path').attr('d', roundedBar(0, yy, Math.max(1, x(it.v)), bh, 4)).attr('fill', it.c);
      f.g.append('text').attr('x', x(it.v) + 6).attr('y', yy + bh / 2 + 3.5).attr('fill', '#e8eef7').attr('font-size', 10.5).text(LK.fmt.compact(it.v));
    });
    LK.legend('#mcCapLeg', [{ label: 'simulated', color: ICE, kind: 'rect' }, { label: 'formula', color: AMBER, kind: 'rect' }, { label: 'the bank’s own', color: GREY, kind: 'rect' }]);
  }
  function renderTail(el) {
    const S = ST.sim;
    const groups = ST.book.seg.filter((s) => s.ead > 0).map((s) => ({ label: s.name, vals: [s.el, S.tail[s.s]],
      right: '× ' + LK.fmt.num(S.tail[s.s] / Math.max(1e-9, s.el), 1), note: 'tail loss ÷ expected loss' }));
    hbars(el, groups, [{ label: 'expected loss', color: ICE_SOFT }, { label: 'average loss in the worst years', color: RED }], { r: 48 });
    LK.legend('#mcTailLeg', [{ label: 'expected loss', color: ICE_SOFT, kind: 'rect' }, { label: 'average loss beyond the ' + LK.fmt.pct(ST.conf, 1) + ' level', color: RED, kind: 'rect' }]);
  }
  function renderNTable() {
    const S = ST.sim, ead = ST.book.tot.ead, f = LK.fmt;
    const t = LK.el('table', { class: 'lk-table' });
    t.append(LK.el('thead', null, LK.el('tr', null, ['Year', 'Probability', 'Economy Z', 'Loss · formula', 'Loss · simulated', '% of book']
      .map((h, i) => LK.el('th', { class: i ? 'r' : '', text: h })))));
    const tb = LK.el('tbody');
    for (const N of [10, 25, 100, 250, 1000]) {
      const z = LK.normInv(1 / N), lf = lossAt(z, z), ls = N <= S.N ? LK.percentile(S.sorted, 1 - 1 / N) : NaN;
      tb.append(LK.el('tr', { class: N === Math.round(1 / (1 - ST.conf)) ? 'hl' : '' }, ['1-in-' + f.num(N, 0), f.pct(1 / N, 1), f.num(z, 2), money(lf),
        isFinite(ls) ? money(ls) : '–', f.pct(lf / ead, 2)].map((v, i) => LK.el('td', { class: i ? 'r' : 'nw', text: v }))));
    }
    t.append(tb);
    LK.$('#mcNTable').replaceChildren(t, LK.el('p', { class: 'note', style: { marginTop: '8px' },
      text: 'The formula column assumes one common factor (correlation 1); the simulated column follows the settings above.' }));
  }

  // ── controls + orchestration ───────────────────────────────────────────────────────────────────────────────
  function renderControls() {
    seg(LK.$('#mcMode'), [{ label: 'Frozen', value: 'frozen' }, { label: 'Live', value: 'live' }], (v) => {
      ST.mode = v; if (v === 'live') ST.seed = (Date.now() % 2147483647) | 1; stopAnim(); resim(); renderControls();
    }, ST.mode);
    seg(LK.$('#mcYears'), [1000, 5000, 20000, 100000].map((n) => ({ label: LK.fmt.num(n, 0), value: n, disabled: ST.mode === 'frozen' && n !== 5000 })),
      (v) => { if (ST.mode === 'frozen') return; ST.years = v; stopAnim(); resim(); renderControls(); }, ST.mode === 'frozen' ? 5000 : ST.years);
    seg(LK.$('#mcConf'), CONFS.map((c) => ({ label: LK.fmt.pct(c, c === 0.995 || c === 0.999 ? 1 : 0), value: c })), (v) => {
      ST.conf = v; stopAnim(); refreshAll(); renderControls();
    }, ST.conf);
  }
  function bindRange(id, key, fmtv, after) {
    const inp = LK.$('#' + id), out = LK.$('#' + id + 'V');
    let t = 0;
    inp.addEventListener('input', () => {
      ST[key] = +inp.value; out.textContent = fmtv(ST[key]);
      clearTimeout(t); t = setTimeout(after, 140);
    });
  }
  let figsReady = false;
  function resim() {
    simulate();
    ST.shown = 0;
    if (!figsReady) return;
    buildSim();
    showUpTo(ST.sim.N, null);
    renderResults();
  }
  function refreshAll() {
    buildBook();
    renderBookKpis();
    if (figsReady) {
      F.map.redraw(); renderZRead();
      F.rwa.redraw(); renderSegTable();
      LK.legend('#mcMapLeg', [{ label: 'households: mortgages, other retail', color: ICE, kind: 'ring' }, { label: 'corporates, institutions, public sector', color: AMBER, kind: 'ring' }]);
      LK.legend('#mcRwaLeg', [{ label: 'model (Basel formula)', color: AMBER, kind: 'rect' }, { label: 'reported by the bank', color: GREY, kind: 'rect' }]);
    }
    resim();
  }
  async function init() {
    try {
      ST.D = await fetch('data/learn/ml-mc.json').then((r) => r.json());
    } catch (e) { LK.$('#resMC').textContent = 'Data did not load.'; return; }
    const ex = LK.$('#mcExcluded'); if (ex && ST.D.excluded) ex.textContent = ST.D.excluded;
    buildBook(); simulate();
    renderResultsHeroOnly();
    LK.onVisible(LK.$('#mc'), () => {
      figsReady = true;
      renderBankChips(); renderControls();
      F.map = LK.responsive(LK.$('#mcMap'), () => renderMap(LK.$('#mcMap')));
      F.rwa = LK.responsive(LK.$('#mcRwa'), () => renderRwa(LK.$('#mcRwa')));
      LK.$('#mcZ').addEventListener('input', (ev) => { ST.z = +ev.target.value; F.mapPlace && F.mapPlace(ST.z); renderZRead(); });
      bindRange('mcRho', 'rho', (v) => LK.fmt.num(v, 2), () => { stopAnim(); resim(); });
      bindRange('mcPdm', 'pdm', (v) => LK.fmt.num(v, 1), () => { stopAnim(); refreshAll(); });
      bindRange('mcLgdm', 'lgdm', (v) => LK.fmt.num(v, 1), () => { stopAnim(); refreshAll(); });
      LK.$('#mcPlay').addEventListener('click', play);
      LK.$('#mcSkip').addEventListener('click', () => { stopAnim(); showUpTo(ST.sim.N, null); renderResults(); });
      let rt = 0;
      window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { if (!ST.playing) { buildSim(); ST.shown = 0; showUpTo(ST.sim.N, null); renderResults(); } }, 250); });
      refreshAll();
    });
  }
  function renderResultsHeroOnly() {
    const S = ST.sim, f = LK.fmt, bank = ST.book.bank, rp = 1 / (1 - ST.conf);
    const r = LK.$('#resMC');
    if (r) r.replaceChildren(document.createTextNode((SHORT[bank.name] || bank.name) + ': a 1-in-' + f.num(rp, 0) + ' year costs '),
      LK.el('b', { text: money(S.varC) }), document.createTextNode(' against ' + money(S.mean) + ' in an average year.'));
  }
  // test hook for headless checks
  window.LearnMC = { state: () => ST, lossQuantile };
  document.addEventListener('DOMContentLoaded', init);
})();
