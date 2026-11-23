/* ═══ learn-ml · chapter 3 · a neural network learns the capital rule ═══════════════════════════════════════════
   Data: data/learn/ml-nn.json — 258 CR6 "Corporates – Other" PD buckets of 21 Nordic IRB banks (31 Dec 2025), the 75/25
   split and the workbook's starting weights. The network and its training are the workbook's '3 NN Training' sheet:
   inputs x₁ = standardised ln PD and x₂ = standardised LGD (training rows' mean and sample SD), H logistic hidden neurons,
   a linear output, full-batch gradient descent on ½·MSE: w ← w − α·∂(½MSE)/∂w, every weight from the same epoch.
   A whole run is computed at once and every epoch is kept, so the page can play, step and scrub through training.
   Colour roles: network = ice, straight line (OLS) = amber, Basel formula = purple; weights + ice / − red;
   training error = ice, validation error = red.                                                                    */
(function () {
  'use strict';
  const ICE = '#4fc3f7', AMBER = '#f5a623', PURPLE = '#a78bfa', RED = '#f06060', GREY = '#8a93a6', TXT = '#a4adbf', INK = '#e8eef7';
  const NEURON = ['#43e097', '#a78bfa', '#e8eef7'];
  const ST = { D: null, H: 3, lr: 1, E: 1000, seed: 0, view: 1000, playing: false, raf: 0, fnLgd: 0.4, surf: 'nn',
               loanLnPd: Math.log(0.01), loanLgd: 0.4, run: null };
  let X1, X2, Y, TR = [], VA = [], STD, OLSB, F = {};

  // ── data prep ──────────────────────────────────────────────────────────────────────────────────────────────
  function prep() {
    const R = ST.D.rows, lp = R.map((r) => Math.log(r.pd));
    TR = R.map((r, i) => (r.set === 'train' ? i : -1)).filter((i) => i >= 0);
    VA = R.map((r, i) => (r.set === 'val' ? i : -1)).filter((i) => i >= 0);
    const m1 = d3.mean(TR, (i) => lp[i]), s1 = d3.deviation(TR, (i) => lp[i]);
    const m2 = d3.mean(TR, (i) => R[i].lgd), s2 = d3.deviation(TR, (i) => R[i].lgd);
    STD = { m1, s1, m2, s2 };
    X1 = Float64Array.from(lp, (v) => (v - m1) / s1);
    X2 = Float64Array.from(R, (r) => (r.lgd - m2) / s2);
    Y = Float64Array.from(R, (r) => r.rw);
    // the straight line: OLS of RW on x₁, x₂ over the training rows (normal equations, 3×3)
    const A = [[0, 0, 0], [0, 0, 0], [0, 0, 0]], bv = [0, 0, 0];
    for (const i of TR) {
      const v = [1, X1[i], X2[i]];
      for (let a = 0; a < 3; a++) { bv[a] += v[a] * Y[i]; for (let c = 0; c < 3; c++) A[a][c] += v[a] * v[c]; }
    }
    OLSB = solve3(A, bv);
  }
  function solve3(A, b) {                         // Gaussian elimination with partial pivoting
    const M = A.map((r, i) => [...r, b[i]]);
    for (let c = 0; c < 3; c++) {
      let p = c; for (let r = c + 1; r < 3; r++) if (Math.abs(M[r][c]) > Math.abs(M[p][c])) p = r;
      [M[c], M[p]] = [M[p], M[c]];
      for (let r = c + 1; r < 3; r++) { const f = M[r][c] / M[c][c]; for (let k = c; k < 4; k++) M[r][k] -= f * M[c][k]; }
    }
    const x = [0, 0, 0];
    for (let r = 2; r >= 0; r--) { let s = M[r][3]; for (let k = r + 1; k < 3; k++) s -= M[r][k] * x[k]; x[r] = s / M[r][r]; }
    return x;
  }
  const std1 = (pd) => (Math.log(pd) - STD.m1) / STD.s1;
  const std2 = (lgd) => (lgd - STD.m2) / STD.s2;
  function basel(pd, lgd, m) {
    const p = LK.clamp(pd, 1e-6, 0.9999), f = (1 - Math.exp(-50 * p)) / (1 - Math.exp(-50)), R = 0.12 * f + 0.24 * (1 - f);
    const bb = Math.pow(0.11852 - 0.05478 * Math.log(p), 2), M = LK.clamp(m > 0 ? m : 2.5, 1, 5);
    return 12.5 * lgd * (LK.normCdf((LK.normInv(p) + Math.sqrt(R) * LK.normInv(0.999)) / Math.sqrt(1 - R)) - p) * (1 + (M - 2.5) * bb) / (1 - 1.5 * bb);
  }
  const olsRW = (x1, x2) => OLSB[0] + OLSB[1] * x1 + OLSB[2] * x2;

  // ── the network: parameters p = [b₁,w₁₁,w₁₂, …, b_H,w_H1,w_H2, v₁…v_H, c] (the workbook's column order) ───────────
  function initParams(H, seed) {
    const P = 4 * H + 1, p = new Float64Array(P);
    if (H === 3 && seed === 0) {
      const I = ST.D.init;
      for (let j = 0; j < 3; j++) { p[3 * j] = I.b[j]; p[3 * j + 1] = I.W[j][0]; p[3 * j + 2] = I.W[j][1]; p[3 * H + j] = I.v[j]; }
      p[4 * H] = I.c;
      return p;
    }
    const rng = LK.rng(9001 + seed * 7919 + H * 31), r2 = (v) => Math.round(v * 100) / 100;
    for (let j = 0; j < H; j++) { p[3 * j + 1] = r2(0.5 * LK.randn(rng)); p[3 * j + 2] = r2(0.5 * LK.randn(rng)); }
    for (let j = 0; j < H; j++) p[3 * j] = r2(0.5 * LK.randn(rng));
    for (let j = 0; j < H; j++) p[3 * H + j] = r2(0.5 * LK.randn(rng));
    return p;
  }
  function predict(p, H, x1, x2) {
    let y = p[4 * H];
    for (let j = 0; j < H; j++) y += p[3 * H + j] / (1 + Math.exp(-(p[3 * j] + p[3 * j + 1] * x1 + p[3 * j + 2] * x2)));
    return y;
  }
  function hidden(p, H, x1, x2) {
    const h = [];
    for (let j = 0; j < H; j++) h.push(1 / (1 + Math.exp(-(p[3 * j] + p[3 * j + 1] * x1 + p[3 * j + 2] * x2))));
    return h;
  }
  function train(H, lr, E, p0) {
    const P = 4 * H + 1, nT = TR.length, snaps = new Float64Array((E + 1) * P), grads = new Float64Array((E + 1) * P);
    const tr = new Float64Array(E + 1), va = new Float64Array(E + 1), p = Float64Array.from(p0), h = new Float64Array(H), g = new Float64Array(P);
    for (let e = 0; e <= E; e++) {
      g.fill(0);
      let se = 0;
      for (const i of TR) {
        const x1 = X1[i], x2 = X2[i];
        let yh = p[4 * H];
        for (let j = 0; j < H; j++) { h[j] = 1 / (1 + Math.exp(-(p[3 * j] + p[3 * j + 1] * x1 + p[3 * j + 2] * x2))); yh += p[3 * H + j] * h[j]; }
        const err = yh - Y[i];
        se += err * err;
        g[4 * H] += err;
        for (let j = 0; j < H; j++) {
          g[3 * H + j] += err * h[j];
          const d = err * p[3 * H + j] * h[j] * (1 - h[j]);
          g[3 * j] += d; g[3 * j + 1] += d * x1; g[3 * j + 2] += d * x2;
        }
      }
      for (let k = 0; k < P; k++) g[k] /= nT;
      let sv = 0;
      for (const i of VA) { const d = predict(p, H, X1[i], X2[i]) - Y[i]; sv += d * d; }
      tr[e] = se / nT; va[e] = sv / VA.length;
      snaps.set(p, e * P); grads.set(g, e * P);
      if (e < E) for (let k = 0; k < P; k++) p[k] -= lr * g[k];
    }
    return { H, P, E, lr, snaps, grads, tr, va };
  }
  const paramsAt = (e) => ST.run.snaps.subarray(e * ST.run.P, (e + 1) * ST.run.P);
  const gradsAt = (e) => ST.run.grads.subarray(e * ST.run.P, (e + 1) * ST.run.P);
  function names(H) {
    const n = [];
    for (let j = 1; j <= H; j++) n.push('b' + j, 'w' + j + '₁', 'w' + j + '₂');
    for (let j = 1; j <= H; j++) n.push('v' + j);
    n.push('c');
    return n;
  }
  function scores(p) {
    const H = ST.run.H, out = {};
    for (const [key, f] of [['nn', (i) => predict(p, H, X1[i], X2[i])], ['ols', (i) => olsRW(X1[i], X2[i])],
      ['basel', (i) => basel(ST.D.rows[i].pd, ST.D.rows[i].lgd, ST.D.rows[i].m)]]) {
      const s = {};
      for (const [set, idx] of [['tr', TR], ['va', VA]]) {
        const ym = d3.mean(idx, (i) => Y[i]);
        let se = 0, st = 0;
        for (const i of idx) { se += (f(i) - Y[i]) ** 2; st += (Y[i] - ym) ** 2; }
        s[set] = { mse: se / idx.length, r2: 1 - se / st };
      }
      out[key] = s;
    }
    return out;
  }

  // ── figure helpers ─────────────────────────────────────────────────────────────────────────────────────────
  function frame(el, h, m) {
    const W = el.clientWidth, H = h || el.clientHeight || 300, svg = LK.svg(el, W, H);
    return { svg, g: svg.append('g').attr('transform', `translate(${m.l},${m.t})`), W, H, w: W - m.l - m.r, h: H - m.t - m.b };
  }
  function axisTitle(g, x, y, text, anchor = 'start') {
    g.append('text').attr('x', x).attr('y', y).attr('fill', '#7b8497').attr('font-size', 9.5).attr('text-anchor', anchor).text(text);
  }
  const pdAxis = (x) => d3.axisBottom(x).tickValues([0.0001, 0.001, 0.01, 0.1, 1]).tickFormat((v) => LK.fmt.pct(v, v < 0.001 ? 2 : v < 0.01 ? 1 : 0));
  const lgdColor = d3.scaleSequential().domain([0.1, 0.5]).interpolator(d3.interpolateRgbBasis(['#24506b', '#3f8fb8', '#7fd0f5', '#d9f3ff'])).clamp(true);

  // ── step 1: data, the network diagram, one loan ────────────────────────────────────────────────────────────
  function renderData(el) {
    const m = { l: 48, r: 12, t: 10, b: 34 }, f = frame(el, el.clientHeight, m), R = ST.D.rows;
    const x = d3.scaleLog().domain([0.0001, 1]).range([0, f.w]), y = d3.scaleLinear().domain([0, 2.6]).range([f.h, 0]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), pdAxis(x));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(6).tickFormat((v) => LK.fmt.pct(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'PD of the bucket (log scale)', 'end');
    axisTitle(f.g, -40, -2, 'risk weight');
    const g = f.g.append('g');
    R.forEach((r) => {
      const c = lgdColor(r.lgd), tr = r.set === 'train';
      g.append('circle').attr('cx', x(r.pd)).attr('cy', y(r.rw)).attr('r', 3.6).attr('fill', tr ? c : 'none').attr('stroke', tr ? '#0b0f17' : c)
        .attr('stroke-width', tr ? 1 : 1.5)
        .on('pointermove', (ev) => LK.tip.show(ev, r.bank + ' · ' + r.approach + ' · ' + r.bucket, [{ value: LK.fmt.pct(r.rw, 1), label: 'risk weight', color: c, dot: true },
          { value: LK.fmt.pct(r.pd, 2), label: 'PD' }, { value: LK.fmt.pct(r.lgd, 1), label: 'LGD' }, { value: LK.fmt.num(r.ead, 0) + ' m', label: 'EAD, EUR' }],
          tr ? 'training bucket' : 'validation bucket: never used to train'))
        .on('pointerleave', () => LK.tip.hide());
    });
    LK.legend('#nnDataLeg', [{ label: 'LGD 15%', color: lgdColor(0.15), kind: 'dot' }, { label: '25%', color: lgdColor(0.25), kind: 'dot' },
      { label: '35%', color: lgdColor(0.35), kind: 'dot' }, { label: '45%', color: lgdColor(0.45), kind: 'dot' },
      { label: 'filled = training (' + TR.length + ')', color: GREY, kind: 'dot' }, { label: 'ring = validation (' + VA.length + ')', color: GREY, kind: 'ring' }]);
  }
  function renderNet(el) {
    const W = el.clientWidth, H = el.clientHeight, svg = LK.svg(el, W, H), run = ST.run, Hn = run.H, p = paramsAt(ST.view);
    const x1 = std1(Math.exp(ST.loanLnPd)), x2 = std2(ST.loanLgd), h = hidden(p, Hn, x1, x2), yh = predict(p, Hn, x1, x2);
    const colX = [W * 0.16, W * 0.5, W * 0.8];
    const inY = [H * 0.34, H * 0.68], hidY = d3.range(Hn).map((j) => H * (Hn === 1 ? 0.5 : 0.12 + 0.76 * j / (Hn - 1))), outY = H * 0.5;
    const maxW = Math.max(1, d3.max(p, (v) => Math.abs(v)));
    const wcol = (v) => (v >= 0 ? ICE : RED), wid = (v) => 0.6 + 4.2 * Math.min(1, Math.abs(v) / maxW);
    const nm = names(Hn), edges = [];
    for (let j = 0; j < Hn; j++) {
      edges.push({ x1: colX[0], y1: inY[0], x2: colX[1], y2: hidY[j], v: p[3 * j + 1], n: nm[3 * j + 1], t: 'ln PD → neuron ' + (j + 1) });
      edges.push({ x1: colX[0], y1: inY[1], x2: colX[1], y2: hidY[j], v: p[3 * j + 2], n: nm[3 * j + 2], t: 'LGD → neuron ' + (j + 1) });
      edges.push({ x1: colX[1], y1: hidY[j], x2: colX[2], y2: outY, v: p[3 * Hn + j], n: nm[3 * Hn + j], t: 'neuron ' + (j + 1) + ' → risk weight' });
    }
    svg.append('g').selectAll('line').data(edges).join('line').attr('x1', (d) => d.x1).attr('y1', (d) => d.y1).attr('x2', (d) => d.x2).attr('y2', (d) => d.y2)
      .attr('stroke', (d) => wcol(d.v)).attr('stroke-width', (d) => wid(d.v)).attr('stroke-opacity', 0.75).attr('stroke-linecap', 'round')
      .on('pointermove', (ev, d) => LK.tip.show(ev, d.t, [{ color: wcol(d.v), value: LK.fmt.num(d.v, 3), label: d.n }])).on('pointerleave', () => LK.tip.hide());
    svg.append('g').selectAll('line').data(edges).join('line').attr('x1', (d) => d.x1).attr('y1', (d) => d.y1).attr('x2', (d) => d.x2).attr('y2', (d) => d.y2)
      .attr('stroke', 'transparent').attr('stroke-width', 12)
      .on('pointermove', (ev, d) => LK.tip.show(ev, d.t, [{ color: wcol(d.v), value: LK.fmt.num(d.v, 3), label: d.n }], 'width = size of the weight')).on('pointerleave', () => LK.tip.hide());
    const node = (cx, cy, r, fill, label, val, anchor) => {
      const g = svg.append('g');
      g.append('circle').attr('cx', cx).attr('cy', cy).attr('r', r + 6).attr('fill', 'rgba(79,195,247,0.08)');
      g.append('circle').attr('cx', cx).attr('cy', cy).attr('r', r).attr('fill', fill).attr('stroke', INK).attr('stroke-width', 1.5);
      g.append('text').attr('x', cx + (anchor === 'end' ? -r - 8 : r + 8)).attr('y', cy - 2).attr('text-anchor', anchor || 'start').attr('fill', INK)
        .attr('font-size', 10.5).text(label);
      g.append('text').attr('x', cx + (anchor === 'end' ? -r - 8 : r + 8)).attr('y', cy + 12).attr('text-anchor', anchor || 'start').attr('fill', TXT)
        .attr('font-size', 10).text(val);
      return g;
    };
    node(colX[0], inY[0], 11, '#0b0f17', 'ln PD', 'x₁ = ' + LK.fmt.signed(x1, 2), 'end');
    node(colX[0], inY[1], 11, '#0b0f17', 'LGD', 'x₂ = ' + LK.fmt.signed(x2, 2), 'end');
    hidY.forEach((yy, j) => {
      const g = node(colX[1], yy, Hn > 4 ? 9 : 12, `rgba(232,238,247,${(0.08 + 0.85 * h[j]).toFixed(3)})`, 'h' + (j + 1), LK.fmt.num(h[j], 2));
      g.style('cursor', 'help').on('pointermove', (ev) => LK.tip.show(ev, 'Hidden neuron ' + (j + 1), [
        { value: LK.fmt.num(p[3 * j], 3), label: 'bias b' }, { value: LK.fmt.num(p[3 * j + 1], 3), label: 'w × ln PD' }, { value: LK.fmt.num(p[3 * j + 2], 3), label: 'w × LGD' },
        { value: LK.fmt.num(h[j], 3), label: 'output h for this loan' }, { value: LK.fmt.num(p[3 * Hn + j], 3), label: 'v: how much it counts' }],
        'h = 1 ÷ (1 + e^−(b + w₁x₁ + w₂x₂)) — a logit')).on('pointerleave', () => LK.tip.hide());
    });
    const og = svg.append('g');
    og.append('circle').attr('cx', colX[2]).attr('cy', outY).attr('r', 20).attr('fill', 'rgba(79,195,247,0.08)');
    og.append('circle').attr('cx', colX[2]).attr('cy', outY).attr('r', 14).attr('fill', 'rgba(232,238,247,0.12)').attr('stroke', INK).attr('stroke-width', 1.5);
    og.append('text').attr('x', colX[2]).attr('y', outY + 32).attr('text-anchor', 'middle').attr('fill', INK).attr('font-size', 10.5).text('risk weight ' + LK.fmt.pct(yh, 1));
    og.append('text').attr('x', colX[2]).attr('y', outY + 46).attr('text-anchor', 'middle').attr('fill', TXT).attr('font-size', 10).text('c = ' + LK.fmt.num(p[4 * Hn], 2));
    svg.append('text').attr('x', 8).attr('y', H - 8).attr('fill', '#7b8497').attr('font-size', 9.5)
      .text('epoch ' + LK.fmt.num(ST.view, 0) + ' · ' + run.P + ' weights · ice = positive, red = negative');
    // outputs
    const pd = Math.exp(ST.loanLnPd), b = basel(pd, ST.loanLgd, 2.5), o = olsRW(x1, x2);
    const card = (lab, col, v, sub) => LK.el('div', null, LK.el('div', { class: 'l' }, LK.el('i', { style: { '--c': col } }), lab),
      LK.el('div', { class: 'v', text: LK.fmt.pct(v, 1) }), LK.el('div', { class: 's', text: sub }));
    LK.$('#nnOut').replaceChildren(card('Network', ICE, yh, 'capital per NOK 100m: ' + LK.fmt.num(8 * yh, 1) + 'm'),
      card('Straight line', AMBER, o, 'capital per NOK 100m: ' + LK.fmt.num(8 * o, 1) + 'm'),
      card('Basel formula', PURPLE, b, 'maturity 2.5 years'));
    LK.$('#nnPdV').textContent = LK.fmt.pct(pd, pd < 0.001 ? 3 : 2);
    LK.$('#nnLgdV').textContent = LK.fmt.pct(ST.loanLgd, 0);
  }

  // ── step 2: loss, gradients, function, surface ─────────────────────────────────────────────────────────────
  function renderLoss(el) {
    const m = { l: 52, r: 14, t: 10, b: 30 }, f = frame(el, el.clientHeight, m), run = ST.run, e = ST.view;
    const x = d3.scaleLinear().domain([0, run.E]).range([0, f.w]);
    const top = Math.max(1, d3.max([run.tr[0], run.va[0]])), lo = Math.min(0.01, d3.min(run.tr) * 0.9, d3.min(run.va) * 0.9);
    const finite = isFinite(top) && top < 1e6;
    const y = d3.scaleLog().domain([lo, finite ? top * 1.2 : 1e3]).range([f.h, 0]).clamp(true);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(5).tickFormat((v) => LK.fmt.num(v, 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).tickValues([0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 10, 100, 1000].filter((v) => v >= y.domain()[0] && v <= y.domain()[1]))
      .tickFormat((v) => (v >= 1 ? LK.fmt.num(v, 0) : String(v))), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 26, 'epoch', 'end');
    axisTitle(f.g, -44, -2, 'mean squared error');
    const olsMse = scores(paramsAt(0)).ols.tr.mse;
    f.g.append('line').attr('x1', 0).attr('x2', f.w).attr('y1', y(olsMse)).attr('y2', y(olsMse)).attr('stroke', AMBER).attr('stroke-width', 1.5);
    const step = Math.max(1, Math.floor(e / 700));
    const line = (arr) => { const pts = []; for (let i = 0; i <= e; i += step) if (isFinite(arr[i])) pts.push([x(i), y(arr[i])]); if (isFinite(arr[e])) pts.push([x(e), y(arr[e])]); return pts; };
    f.g.append('path').attr('d', d3.line()(line(run.va))).attr('fill', 'none').attr('stroke', RED).attr('stroke-width', 2);
    f.g.append('path').attr('d', d3.line()(line(run.tr))).attr('fill', 'none').attr('stroke', ICE).attr('stroke-width', 2);
    if (isFinite(run.tr[e])) {
      f.g.append('circle').attr('cx', x(e)).attr('cy', y(run.tr[e])).attr('r', 4.5).attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      f.g.append('circle').attr('cx', x(e)).attr('cy', y(run.va[e])).attr('r', 4.5).attr('fill', RED).attr('stroke', '#0b0f17').attr('stroke-width', 2);
    }
    const ov = f.g.append('rect').attr('width', f.w).attr('height', f.h).attr('fill', 'transparent');
    ov.on('pointermove', (ev) => {
      const i = LK.clamp(Math.round(x.invert(d3.pointer(ev)[0])), 0, e);
      LK.tip.show(ev, 'epoch ' + LK.fmt.num(i, 0), [{ color: ICE, value: LK.fmt.num(run.tr[i], 4), label: 'training' }, { color: RED, value: LK.fmt.num(run.va[i], 4), label: 'validation' },
        { color: AMBER, value: LK.fmt.num(olsMse, 4), label: 'straight line (training)' }]);
    }).on('pointerleave', () => LK.tip.hide()).on('click', (ev) => setView(LK.clamp(Math.round(x.invert(d3.pointer(ev)[0])), 0, run.E)));
    LK.legend('#nnLossLeg', [{ label: 'training buckets', color: ICE }, { label: 'validation buckets', color: RED }, { label: 'straight line (OLS), training', color: AMBER }]);
    const vmin = d3.minIndex(run.va.subarray(0, e + 1));
    const rd = LK.$('#nnLossRead');
    if (!isFinite(run.tr[e]) || run.tr[e] > 10) {
      rd.replaceChildren(LK.el('b', { text: 'The training has blown up.' }), document.createTextNode(' The steps are so large that every update overshoots the valley: lower the learning rate.'));
    } else {
      rd.replaceChildren(document.createTextNode('Epoch ' + LK.fmt.num(e, 0) + ': training '), LK.el('b', { text: LK.fmt.num(run.tr[e], 4) }),
        document.createTextNode(', validation '), LK.el('b', { text: LK.fmt.num(run.va[e], 4) }),
        document.createTextNode(' (lowest ' + LK.fmt.num(run.va[vmin], 4) + ' at epoch ' + LK.fmt.num(vmin, 0) + '). The straight line: ' + LK.fmt.num(olsMse, 4) + '.'));
    }
  }
  function renderGrad(el) {
    const run = ST.run, g = gradsAt(ST.view), nm = names(run.H), n = nm.length;
    const rowH = Math.max(9, Math.min(17, (el.clientHeight - 44) / n)), m = { l: 44, r: 56, t: 6, b: 36 };
    const H = m.t + m.b + n * rowH;
    el.style.height = Math.max(H, 120) + 'px';
    const f = frame(el, H, m);
    const lim = Math.max(1e-3, d3.max(g, (v) => Math.abs(v)));
    const x = d3.scaleSymlog().constant(1e-4).domain([-lim, lim]).range([0, f.w]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${n * rowH})`), d3.axisBottom(x).tickValues([-lim, 0, lim]).tickFormat((v) => (v === 0 ? '0' : LK.fmt.num(v, lim < 0.01 ? 4 : 3))));
    f.g.append('line').attr('x1', x(0)).attr('x2', x(0)).attr('y1', 0).attr('y2', n * rowH).attr('stroke', 'rgba(255,255,255,0.25)');
    nm.forEach((name, k) => {
      const v = g[k], yy = k * rowH, bh = Math.max(3, rowH - 4);
      f.g.append('text').attr('x', -8).attr('y', yy + rowH / 2 + 3.5).attr('text-anchor', 'end').attr('fill', TXT).attr('font-size', Math.min(10, rowH - 1)).text(name);
      const x0 = Math.min(x(0), x(v)), wv = Math.abs(x(v) - x(0));
      f.g.append('rect').attr('x', x0).attr('y', yy + (rowH - bh) / 2).attr('width', Math.max(0.5, wv)).attr('height', bh).attr('rx', 2).attr('fill', v >= 0 ? ICE : RED)
        .on('pointermove', (ev) => LK.tip.show(ev, 'Weight ' + name + ' · epoch ' + LK.fmt.num(ST.view, 0), [{ color: v >= 0 ? ICE : RED, value: LK.fmt.num(v, 6), label: 'gradient ∂(½MSE)/∂' + name },
          { value: LK.fmt.num(paramsAt(ST.view)[k], 4), label: 'current value' }, { value: LK.fmt.signed(-run.lr * v, 6), label: 'next step = −α × gradient' }]))
        .on('pointerleave', () => LK.tip.hide());
      if (rowH >= 12) f.g.append('text').attr('x', f.w + 6).attr('y', yy + rowH / 2 + 3.5).attr('fill', '#7b8497').attr('font-size', 9).text(LK.fmt.num(v, 4));
    });
    axisTitle(f.g, f.w, n * rowH + 32, 'gradient (symmetric log scale)', 'end');
  }
  function renderFn(el) {
    const m = { l: 48, r: 66, t: 10, b: 34 }, f = frame(el, el.clientHeight, m), R = ST.D.rows, p = paramsAt(ST.view), H = ST.run.H, L = ST.fnLgd;
    const x = d3.scaleLog().domain([0.0001, 1]).range([0, f.w]), y = d3.scaleLinear().domain([0, 2.6]).range([f.h, 0]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), pdAxis(x));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(6).tickFormat((v) => LK.fmt.pct(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'PD (log scale)', 'end');
    axisTitle(f.g, -40, -2, 'risk weight');
    R.forEach((r) => {
      const near = Math.abs(r.lgd - L) <= 0.05, tr = r.set === 'train';
      f.g.append('circle').attr('cx', x(r.pd)).attr('cy', y(r.rw)).attr('r', near ? 3.4 : 2.4)
        .attr('fill', tr ? (near ? '#c3c8d4' : 'rgba(138,147,166,0.35)') : 'none').attr('stroke', tr ? 'none' : (near ? '#c3c8d4' : 'rgba(138,147,166,0.45)')).attr('stroke-width', 1.2);
    });
    const grid = d3.range(Math.log(0.0003), Math.log(0.3) + 1e-9, 0.06).map(Math.exp);
    const curve = (fn) => grid.map((pd) => [x(pd), y(LK.clamp(fn(pd), -0.2, 2.75))]);
    const lines = [
      { c: PURPLE, w: 2, d: curve((pd) => basel(pd, L, 2.5)), lab: 'Basel' },
      { c: AMBER, w: 2, d: curve((pd) => olsRW(std1(pd), std2(L))), lab: 'straight line' },
      { c: ICE, w: 2.8, d: curve((pd) => predict(p, H, std1(pd), std2(L))), lab: 'network' }];
    const ends = [];
    lines.forEach((l) => {
      f.g.append('path').attr('d', d3.line()(l.d)).attr('fill', 'none').attr('stroke', l.c).attr('stroke-width', l.w).attr('stroke-linejoin', 'round');
      ends.push({ y: l.d[l.d.length - 1][1], lab: l.lab, c: l.c });
    });
    ends.sort((a, b) => a.y - b.y);                                // end labels with leader lines, nudged apart
    let prev = -Infinity;
    ends.forEach((e) => {
      const ly = Math.max(e.y, prev + 13); prev = ly;
      f.g.append('line').attr('x1', x(0.3)).attr('x2', x(0.3) + 8).attr('y1', e.y).attr('y2', ly).attr('stroke', e.c).attr('stroke-width', 1);
      f.g.append('text').attr('x', x(0.3) + 11).attr('y', ly + 3.5).attr('fill', TXT).attr('font-size', 10).text(e.lab);
    });
    const ov = f.g.append('rect').attr('width', f.w).attr('height', f.h).attr('fill', 'transparent');
    ov.on('pointermove', (ev) => {
      const pd = LK.clamp(x.invert(d3.pointer(ev)[0]), 0.0003, 0.3);
      LK.tip.show(ev, 'PD ' + LK.fmt.pct(pd, 2) + ' · LGD ' + LK.fmt.pct(L, 0), [{ color: ICE, value: LK.fmt.pct(predict(p, H, std1(pd), std2(L)), 1), label: 'network' },
        { color: AMBER, value: LK.fmt.pct(olsRW(std1(pd), std2(L)), 1), label: 'straight line' }, { color: PURPLE, value: LK.fmt.pct(basel(pd, L, 2.5), 1), label: 'Basel formula' }],
        'brighter dots: buckets with LGD within 5 points of ' + LK.fmt.pct(L, 0));
    }).on('pointerleave', () => LK.tip.hide());
    LK.legend('#nnFnLeg', [{ label: 'network', color: ICE }, { label: 'straight line (OLS)', color: AMBER }, { label: 'Basel formula, maturity 2.5y', color: PURPLE },
      { label: 'buckets (bright: LGD ± 5 points)', color: '#c3c8d4', kind: 'dot' }]);
  }
  const rwColor = d3.scaleSequential().domain([0, 2.2]).interpolator(d3.interpolateRgbBasis(['#0b1a28', '#14507a', '#3f9fd6', '#a9e3fb', '#f2fbff'])).clamp(true);
  const diffColor = d3.scaleDiverging().domain([-0.6, 0, 0.6]).interpolator(d3.interpolateRgbBasis(['#4fc3f7', '#202836', '#f06060'])).clamp(true);
  function renderSurf(el) {
    el.replaceChildren();
    const W = el.clientWidth, Hh = el.clientHeight, m = { l: 48, r: 10, t: 6, b: 30 }, w = W - m.l - m.r, h = Hh - m.t - m.b;
    const p = paramsAt(ST.view), Hn = ST.run.H, nx = 96, ny = 56;
    const lp0 = Math.log(0.0001), lp1 = Math.log(0.6), lg0 = 0.0, lg1 = 0.7;
    const off = document.createElement('canvas'); off.width = nx; off.height = ny;
    const octx = off.getContext('2d'), img = octx.createImageData(nx, ny);
    for (let j = 0; j < ny; j++) for (let i = 0; i < nx; i++) {
      const pd = Math.exp(lp0 + (lp1 - lp0) * (i + 0.5) / nx), lgd = lg1 - (lg1 - lg0) * (j + 0.5) / ny;
      const nn = predict(p, Hn, std1(pd), std2(lgd)), bz = basel(pd, lgd, 2.5);
      const v = ST.surf === 'nn' ? nn : ST.surf === 'basel' ? bz : nn - bz;
      const c = d3.rgb(ST.surf === 'diff' ? diffColor(v) : rwColor(v)), k = (j * nx + i) * 4;
      img.data[k] = c.r; img.data[k + 1] = c.g; img.data[k + 2] = c.b; img.data[k + 3] = 255;
    }
    octx.putImageData(img, 0, 0);
    const dpr = Math.min(window.devicePixelRatio || 1, 2), cv = LK.el('canvas', { class: 'layer' });
    cv.width = Math.round(W * dpr); cv.height = Math.round(Hh * dpr); cv.style.width = W + 'px'; cv.style.height = Hh + 'px';
    el.append(cv);
    const ctx = cv.getContext('2d'); ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.imageSmoothingEnabled = true;
    ctx.drawImage(off, m.l, m.t, w, h);
    const svg = d3.select(el).append('svg').attr('class', 'layer').attr('width', W).attr('height', Hh).attr('font-family', 'IBM Plex Mono, monospace');
    const g = svg.append('g').attr('transform', `translate(${m.l},${m.t})`);
    const x = d3.scaleLog().domain([0.0001, 0.6]).range([0, w]), y = d3.scaleLinear().domain([lg0, lg1]).range([h, 0]);
    LK.axis(g.append('g').attr('transform', `translate(0,${h})`), d3.axisBottom(x).tickValues([0.0001, 0.001, 0.01, 0.1]).tickFormat((v) => LK.fmt.pct(v, v < 0.001 ? 2 : v < 0.01 ? 1 : 0)));
    LK.axis(g.append('g'), d3.axisLeft(y).ticks(6).tickFormat((v) => LK.fmt.pct(v, 0)));
    axisTitle(g, w, h + 26, 'PD (log scale)', 'end');
    axisTitle(g, -40, -0, 'LGD');
    ST.D.rows.forEach((r) => g.append('circle').attr('cx', x(r.pd)).attr('cy', y(r.lgd)).attr('r', 1.8).attr('fill', 'rgba(255,255,255,0.75)').attr('stroke', 'rgba(5,8,16,.7)').attr('stroke-width', 0.6));
    const ov = g.append('rect').attr('width', w).attr('height', h).attr('fill', 'transparent');
    ov.on('pointermove', (ev) => {
      const [px, py] = d3.pointer(ev), pd = x.invert(px), lgd = y.invert(py), nn = predict(p, Hn, std1(pd), std2(lgd)), bz = basel(pd, lgd, 2.5);
      LK.tip.show(ev, 'PD ' + LK.fmt.pct(pd, 2) + ' · LGD ' + LK.fmt.pct(lgd, 0), [{ color: ICE, value: LK.fmt.pct(nn, 0), label: 'network' },
        { color: PURPLE, value: LK.fmt.pct(bz, 0), label: 'Basel formula' }, { value: LK.fmt.spct(nn - bz, 0), label: 'difference' }], 'white dots: where the data are');
    }).on('pointerleave', () => LK.tip.hide());
    const leg = ST.surf === 'diff'
      ? [-0.6, -0.3, 0, 0.3, 0.6].map((v) => ({ label: (v > 0 ? '+' : '') + LK.fmt.pct(v, 0), color: diffColor(v), kind: 'rect' }))
      : [0, 0.5, 1, 1.5, 2].map((v) => ({ label: LK.fmt.pct(v, 0) + (v === 2 ? '+' : ''), color: rwColor(v), kind: 'rect' }));
    LK.legend('#nnSurfLeg', [...leg, { label: 'data buckets', color: '#e8eef7', kind: 'dot' }]);
  }

  // ── step 3: scorecard, predicted vs actual, inside the black box, overfitting lab ──────────────────────────
  function renderScore() {
    const s = scores(paramsAt(ST.view)), f = LK.fmt;
    const t = LK.el('table', { class: 'lk-table' });
    t.append(LK.el('thead', null, LK.el('tr', null, ['Measure', 'Network (' + ST.run.P + ' weights, epoch ' + f.num(ST.view, 0) + ')', 'Straight line (3 weights)', 'Basel formula (no fitting)']
      .map((h, i) => LK.el('th', { class: i ? 'r' : '', text: h })))));
    const tb = LK.el('tbody'), row = (lab, fn, hl) => tb.append(LK.el('tr', { class: hl ? 'hl' : '' }, [lab, fn(s.nn), fn(s.ols), fn(s.basel)].map((v, i) => LK.el('td', { class: i ? 'r' : '', text: v }))));
    row('Mean squared error · training', (x) => f.num(x.tr.mse, 4));
    row('Mean squared error · validation', (x) => f.num(x.va.mse, 4), true);
    row('R² · training', (x) => f.pct(x.tr.r2, 1));
    row('R² · validation', (x) => f.pct(x.va.r2, 1), true);
    row('Typical error on validation (RMSE)', (x) => f.pct(Math.sqrt(x.va.mse), 1) + ' pts');
    t.append(tb);
    LK.$('#nnScore').replaceChildren(t);
    return s;
  }
  function renderPva(el) {
    const m = { l: 48, r: 12, t: 10, b: 34 }, f = frame(el, el.clientHeight, m), p = paramsAt(ST.view), H = ST.run.H;
    const x = d3.scaleLinear().domain([0, 2.6]).range([0, f.w]), y = d3.scaleLinear().domain([-0.5, 2.6]).range([f.h, 0]);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(6).tickFormat((v) => LK.fmt.pct(v, 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(7).tickFormat((v) => LK.fmt.pct(v, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'actual risk weight', 'end');
    axisTitle(f.g, -40, -2, 'predicted');
    f.g.append('line').attr('x1', x(0)).attr('y1', y(0)).attr('x2', x(2.6)).attr('y2', y(2.6)).attr('stroke', GREY).attr('stroke-width', 1.2);
    f.g.append('line').attr('x1', 0).attr('x2', f.w).attr('y1', y(0)).attr('y2', y(0)).attr('stroke', 'rgba(255,255,255,0.2)');
    for (const i of VA) {
      const r = ST.D.rows[i], o = olsRW(X1[i], X2[i]), nn = predict(p, H, X1[i], X2[i]);
      f.g.append('path').attr('d', d3.symbol(d3.symbolTriangle, 46)()).attr('transform', `translate(${x(Y[i])},${y(LK.clamp(o, -0.5, 2.6))})`).attr('fill', AMBER).attr('stroke', '#0b0f17').attr('stroke-width', 1.2);
      f.g.append('circle').attr('cx', x(Y[i])).attr('cy', y(LK.clamp(nn, -0.5, 2.6))).attr('r', 4.5).attr('fill', ICE).attr('stroke', '#0b0f17').attr('stroke-width', 2);
      f.g.append('rect').attr('x', x(Y[i]) - 7).attr('y', Math.min(y(nn), y(o)) - 7).attr('width', 14).attr('height', Math.abs(y(nn) - y(o)) + 14).attr('fill', 'transparent')
        .on('pointermove', (ev) => LK.tip.show(ev, r.bank + ' · ' + r.bucket, [{ value: LK.fmt.pct(Y[i], 1), label: 'actual' }, { color: ICE, dot: true, value: LK.fmt.pct(nn, 1), label: 'network' },
          { color: AMBER, value: LK.fmt.pct(o, 1), label: 'straight line' }])).on('pointerleave', () => LK.tip.hide());
    }
    LK.legend('#nnPvaLeg', [{ label: 'network', color: ICE, kind: 'dot' }, { label: 'straight line', color: AMBER, kind: 'dot' }, { label: 'perfect prediction', color: GREY }]);
  }
  function renderBox(el) {
    const m = { l: 48, r: 46, t: 10, b: 34 }, f = frame(el, el.clientHeight, m), p = paramsAt(ST.view), H = ST.run.H, L = ST.fnLgd;
    const grid = d3.range(Math.log(0.0003), Math.log(0.3) + 1e-9, 0.06).map(Math.exp);
    const series = d3.range(H).map((j) => ({ j, pts: grid.map((pd) => { const h = hidden(p, H, std1(pd), std2(L)); return [pd, p[3 * H + j] * h[j]]; }) }));
    series.forEach((s) => { s.amp = d3.max(s.pts, (d) => Math.abs(d[1])); });
    const order = series.slice().sort((a, b) => b.amp - a.amp);
    const colorOf = new Map(order.map((s, k) => [s.j, k < 3 ? NEURON[k] : 'rgba(138,147,166,0.6)']));
    const lo = Math.min(0, d3.min(series, (s) => d3.min(s.pts, (d) => d[1]))), hi = Math.max(0.2, d3.max(series, (s) => d3.max(s.pts, (d) => d[1])));
    const x = d3.scaleLog().domain([0.0001, 1]).range([0, f.w]), y = d3.scaleLinear().domain([lo * 1.08, hi * 1.08]).range([f.h, 0]).nice();
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), pdAxis(x));
    LK.axis(f.g.append('g'), d3.axisLeft(y).ticks(6).tickFormat((v) => LK.fmt.signed(v * 100, 0)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 29, 'PD (log scale), LGD as in the curves above', 'end');
    axisTitle(f.g, -40, -2, 'adds to RW, pts');
    f.g.append('line').attr('x1', 0).attr('x2', f.w).attr('y1', y(0)).attr('y2', y(0)).attr('stroke', 'rgba(255,255,255,0.3)');
    series.forEach((s) => {
      f.g.append('path').attr('d', d3.line().x((d) => x(d[0])).y((d) => y(d[1]))(s.pts)).attr('fill', 'none').attr('stroke', colorOf.get(s.j)).attr('stroke-width', 2.2);
    });
    // end labels, nudged apart where curves finish close together (a quiet neuron's curve sits near 0)
    const labs = series.map((s) => { const end = s.pts[s.pts.length - 1]; return { j: s.j, x: x(end[0]) + 6, y: y(end[1]) + 3.5 }; }).sort((a, b) => a.y - b.y);
    for (let k = 1; k < labs.length; k++) labs[k].y = Math.max(labs[k].y, labs[k - 1].y + 11);
    labs.forEach((l) => f.g.append('text').attr('class', 'halo').attr('x', l.x).attr('y', l.y).attr('fill', TXT).attr('font-size', 10).text('h' + (l.j + 1)));
    LK.legend('#nnBoxLeg', order.slice(0, 3).map((s) => ({ label: 'neuron ' + (s.j + 1) + ' · v = ' + LK.fmt.num(p[3 * H + s.j], 2), color: colorOf.get(s.j) }))
      .concat(H > 3 ? [{ label: 'other neurons', color: 'rgba(138,147,166,0.6)' }] : []).concat([{ label: 'plus the constant c = ' + LK.fmt.pct(p[4 * H], 0), color: 'transparent' }]));
  }
  function renderOver() {
    const el = LK.$('#nnOver'), run = ST.over;
    const m = { l: 52, r: 26, t: 10, b: 30 }, f = frame(el, el.clientHeight, m);
    const E = run ? run.E : 10000, x = d3.scaleLinear().domain([0, E]).range([0, f.w]);
    const y = d3.scaleLog().domain([0.013, 0.05]).range([f.h, 0]).clamp(true);
    LK.axis(f.g.append('g').attr('transform', `translate(0,${f.h})`), d3.axisBottom(x).ticks(5).tickFormat((v) => LK.fmt.num(v, 0)));
    LK.axis(f.g.append('g'), d3.axisLeft(y).tickValues([0.015, 0.02, 0.03, 0.04]).tickFormat((v) => String(v)), { grid: 1, gridLen: f.w });
    axisTitle(f.g, f.w, f.h + 26, 'epoch', 'end');
    LK.legend('#nnOverLeg', [{ label: 'training', color: ICE }, { label: 'validation', color: RED }, { label: 'best place to stop', color: INK, kind: 'dot' }]);
    if (!run) return;
    const e = ST.overShown, step = Math.max(1, Math.floor(e / 600));
    const line = (arr) => { const pts = []; for (let i = 0; i <= e; i += step) pts.push([x(i), y(arr[i])]); pts.push([x(e), y(arr[e])]); return pts; };
    f.g.append('path').attr('d', d3.line()(line(run.va))).attr('fill', 'none').attr('stroke', RED).attr('stroke-width', 2);
    f.g.append('path').attr('d', d3.line()(line(run.tr))).attr('fill', 'none').attr('stroke', ICE).attr('stroke-width', 2);
    const best = d3.minIndex(run.va.subarray(0, e + 1));
    f.g.append('circle').attr('cx', x(best)).attr('cy', y(run.va[best])).attr('r', 5).attr('fill', INK).attr('stroke', '#0b0f17').attr('stroke-width', 2);
    if (e >= E) {
      LK.$('#nnOverRead').textContent = 'Validation bottoms at epoch ' + LK.fmt.num(best, 0) + ' (' + LK.fmt.num(run.va[best], 4) + ') and ends at ' + LK.fmt.num(run.va[E], 4) + ' (' +
        LK.fmt.spct(run.va[E] / run.va[best] - 1, 0) + '), while training falls from ' + LK.fmt.num(run.tr[best], 4) + ' to ' + LK.fmt.num(run.tr[E], 4) + '.';
    }
  }

  // ── orchestration ──────────────────────────────────────────────────────────────────────────────────────────
  function retrain() {
    ST.run = train(ST.H, ST.lr, ST.E, initParams(ST.H, ST.seed));
    ST.view = Math.min(ST.view, ST.E);
  }
  function setView(e) {
    ST.view = LK.clamp(e, 0, ST.run.E);
    drawAll();
  }
  function drawAll() {
    if (!F.ready) return;
    renderNet(LK.$('#nnNet'));
    renderLoss(LK.$('#nnLoss'));
    renderGrad(LK.$('#nnGrad'));
    renderFn(LK.$('#nnFn'));
    renderSurf(LK.$('#nnSurf'));
    const s = renderScore();
    renderPva(LK.$('#nnPva'));
    renderBox(LK.$('#nnBox'));
    LK.$('#nnStep').textContent = ST.view >= ST.run.E ? '+1 epoch' : '+1 epoch';
    hero(s);
  }
  function hero(s) {
    const r = LK.$('#resNN');
    if (r && ST.H === 3 && ST.seed === 0 && ST.lr === 1 && ST.view === 1000) r.replaceChildren(document.createTextNode('Validation R² '),
      LK.el('b', { text: LK.fmt.pct(s.nn.va.r2, 0) }), document.createTextNode(' for the network against ' + LK.fmt.pct(s.ols.va.r2, 0) + ' for a straight line and ' +
        LK.fmt.pct(s.basel.va.r2, 0) + ' for the Basel formula itself.'));
  }
  function stop() { ST.playing = false; if (ST.raf) cancelAnimationFrame(ST.raf); ST.raf = 0; LK.$('#nnPlay').textContent = '▶ Train'; }
  function play() {
    if (ST.playing) { stop(); return; }
    if (ST.view >= ST.run.E) ST.view = 0;
    ST.playing = true; LK.$('#nnPlay').textContent = '❚❚ Pause';
    const start = ST.view, t0 = performance.now();
    const sched = LK.schedule(ST.run.E - start, { slow: 20, slowSec: 1.6, fastSec: 5 });   // the first epochs slowly, then a sprint
    const tick = () => {
      const e = Math.min(ST.run.E, start + sched((performance.now() - t0) / 1000));
      if (e !== ST.view) setView(e);
      if (ST.view >= ST.run.E) { stop(); return; }
      ST.raf = requestAnimationFrame(tick);
    };
    ST.raf = requestAnimationFrame(tick);
  }
  function controls() {
    const segBtns = (sel, items, cur, pick) => LK.$(sel).replaceChildren(...items.map(([v, l]) =>
      LK.el('button', { type: 'button', class: v === cur ? 'on' : '', text: l, onclick: () => pick(v) })));
    segBtns('#nnH', [1, 2, 3, 4, 6, 8].map((v) => [v, String(v)]), ST.H, (v) => { stop(); ST.H = v; retrain(); ST.view = ST.E; controls(); drawAll(); });
    segBtns('#nnEp', [300, 1000, 3000, 10000].map((v) => [v, LK.fmt.num(v, 0)]), ST.E, (v) => { stop(); ST.E = v; retrain(); ST.view = ST.E; controls(); drawAll(); });
    segBtns('#nnSurfView', [['nn', 'Network'], ['basel', 'Basel formula'], ['diff', 'Difference']], ST.surf, (v) => { ST.surf = v; controls(); renderSurf(LK.$('#nnSurf')); });
  }
  function bind() {
    LK.$('#nnPlay').addEventListener('click', play);
    LK.$('#nnStep').addEventListener('click', () => { stop(); if (ST.view >= ST.run.E) { ST.E = ST.run.E + 1; retrain(); controls(); } setView(ST.view + 1); });
    LK.$('#nnReset').addEventListener('click', () => { stop(); setView(0); });
    LK.$('#nnSeed').addEventListener('click', () => { stop(); ST.seed++; retrain(); ST.view = ST.E; drawAll(); });
    const lr = LK.$('#nnLr');
    let t = 0;
    lr.addEventListener('input', () => {
      ST.lr = +lr.value; LK.$('#nnLrV').textContent = LK.fmt.num(ST.lr, 2);
      clearTimeout(t); t = setTimeout(() => { stop(); retrain(); ST.view = ST.E; drawAll(); }, 120);
    });
    LK.$('#nnPd').addEventListener('input', (ev) => { ST.loanLnPd = +ev.target.value; renderNet(LK.$('#nnNet')); });
    LK.$('#nnLgd').addEventListener('input', (ev) => { ST.loanLgd = +ev.target.value; renderNet(LK.$('#nnNet')); });
    LK.$('#nnFnLgd').addEventListener('input', (ev) => {
      ST.fnLgd = +ev.target.value; LK.$('#nnFnLgdV').textContent = LK.fmt.pct(ST.fnLgd, 0);
      renderFn(LK.$('#nnFn')); renderBox(LK.$('#nnBox'));
    });
    LK.$('#nnOverRun').addEventListener('click', () => {
      ST.over = train(3, 1, 10000, initParams(3, 0)); ST.overShown = 0;
      const t0 = performance.now();
      const go = () => {
        ST.overShown = Math.min(10000, Math.round(10000 * Math.pow(Math.min(1, (performance.now() - t0) / 4500), 1.6)));
        renderOver();
        if (ST.overShown < 10000) requestAnimationFrame(go);
      };
      requestAnimationFrame(go);
    });
  }
  async function init() {
    try { ST.D = await fetch('data/learn/ml-nn.json').then((r) => r.json()); } catch (e) { LK.$('#resNN').textContent = 'Data did not load.'; return; }
    prep(); retrain(); ST.view = ST.E;
    hero(scores(paramsAt(ST.view)));
    LK.onVisible(LK.$('#nn'), () => {
      F.ready = true;
      controls(); bind();
      LK.responsive(LK.$('#nnData'), () => renderData(LK.$('#nnData')));
      let rt = 0, w0 = 0;
      const ro = () => { const w = LK.$('#nn').clientWidth; if (w !== w0) { w0 = w; drawAll(); renderOver(); } };
      window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(ro, 200); });
      ro();
    });
  }
  window.LearnNN = { state: () => ST, params: (e) => Array.from(paramsAt(e == null ? ST.view : e)), scores: () => scores(paramsAt(ST.view)), ols: () => OLSB, std: () => STD };
  document.addEventListener('DOMContentLoaded', init);
})();
