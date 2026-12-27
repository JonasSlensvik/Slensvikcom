/* portfolio-ledger.js — the portfolio's arithmetic in one place, without a page around it, so it can be tested in JavaScriptCore
   (test/portfolio-ledger-test.js). 2026-12-27.

   Before this the page measured results in ways that broke as soon as somebody traded: the value curve left out every position sold
   since, "%" and the drawdown counted a deposit as a gain and a sale as a loss, and the monthly returns, Sharpe and contribution
   replayed today's shares back through time, to months before the first trade.

   One daily ledger instead. For each day: the shares held at the close, what was bought (b) and sold (s), the dividends that went
   ex (dv). Then
     gain   = value + s + dv − b − the value the day before
     return = (1 + the old shares' gain ÷ the value the day before) × (1 + the new shares' gain ÷ everything then at work) − 1
   where the old shares run from yesterday's close to today's (or to the price they were sold at) and the new ones from what was paid
   to the close. So money going in or out is never a gain, and a large purchase at the close doesn't water down the day.
   The returns multiply into an index (`i`, 1 at the start): a time-weighted return, the way funds and indices are measured.
   `g` adds the gains up in kroner; it equals value + everything sold + dividends − everything bought, whatever the prices did. */
(function (root) {
  'use strict';
  const NIL = 1e-6;

  /* tx         [{ isin, date, qty (+ bought, − sold), price }]
     closes     { isin: [[date, price], …] } for every company ever held, not only today's
     dividends  [{ isin, date (ex), nok }], whole amounts
     now        { isin: price }, nowDate: today's prices while the exchange is open, or for a trade newer than the last close */
  function build({ tx, closes, dividends = [], now = {}, nowDate = null }) {
    const T = tx.filter((t) => t.date && t.qty && isFinite(t.price)).slice().sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));
    if (!T.length) return null;
    const isins = [...new Set(T.map((t) => t.isin))], C = {}, all = new Set();
    for (const i of isins) { C[i] = new Map(); for (const [d, p] of closes[i] || []) if (p > 0) { C[i].set(d, +p); all.add(d); } }
    let axis = [...all].sort();
    const first = T[0].date, late = T[T.length - 1].date;
    axis = axis.filter((d) => d >= first);
    for (const d of [nowDate, late]) if (d && (!axis.length || d > axis[axis.length - 1])) axis.push(d);
    const n = axis.length, on = (d) => { let lo = 0, hi = n - 1; while (lo < hi) { const m = (lo + hi) >> 1; if (axis[m] >= d) hi = m; else lo = m + 1; } return lo; };
    // a trade on a Saturday, or from before our prices begin, counts on the next day that has one
    const opening = first < axis[0] && [...all].sort()[0] === axis[0], byDay = axis.map(() => []), divs = axis.map(() => []);
    for (const t of T) byDay[on(t.date)].push(t);
    for (const x of dividends) if (x.date <= axis[n - 1] && isins.includes(x.isin)) divs[on(x.date)].push(x);

    const q = {}, p = {}, Q = {}, P = {}, days = []; for (const i of isins) { q[i] = 0; Q[i] = new Array(n); P[i] = new Array(n); }
    let v0 = 0, idx = 1, gain = 0;
    axis.forEach((d, k) => {
      let b = 0, s = 0, dv = 0; const was = Object.assign({}, q), pw = Object.assign({}, p), sold = {};
      for (const t of byDay[k]) {
        q[t.isin] += t.qty; if (p[t.isin] == null) p[t.isin] = t.price;
        if (t.qty > 0) b += t.qty * t.price; else { s -= t.qty * t.price; const o = sold[t.isin] || (sold[t.isin] = { q: 0, nok: 0 }); o.q -= t.qty; o.nok -= t.qty * t.price; }
      }
      for (const x of divs[k]) dv += x.nok;
      let v = 0;
      for (const i of isins) {
        const c = C[i].get(d) ?? (d === axis[n - 1] && (d === nowDate || !C[i].size) ? now[i] : undefined);
        if (c > 0) p[i] = c;
        if (Math.abs(q[i]) < NIL) q[i] = 0;
        Q[i][k] = q[i]; P[i][k] = p[i] ?? null; if (q[i]) v += q[i] * p[i];
      }
      const g = v + s + dv - b - v0;
      let old = dv, out = 0;                       // what yesterday's shares earned today, and what the ones sold of them brought in
      for (const i of isins) if (was[i] > NIL) { const o = sold[i], n0 = o ? Math.min(o.q, was[i]) : 0; old += (was[i] - n0) * (p[i] - pw[i]); if (n0) { const at = o.nok / o.q; old += n0 * (at - pw[i]); out += n0 * at; } }
      const put = v0 + old - dv - out + b, r1 = v0 > NIL ? old / v0 : 0, r2 = b > NIL && put > NIL ? (g - (v0 > NIL ? old : 0)) / put : 0;
      // holdings older than our prices: day one is where the measuring starts, and the gain up to then is kept in kroner only
      const r = opening && k === 0 ? 0 : (1 + r1) * (1 + r2) - 1;
      idx *= 1 + r; gain += g; v0 = v;
      days.push({ d, v, b, s, dv, g: gain, r, i: idx });
    });
    return { days, axis, isins, Q, P, byDay, divs, opening, start: axis[0], end: axis[n - 1] };
  }

  const from = (L, d) => { const k = L.axis.findIndex((x) => x >= d); return k < 0 ? L.axis.length - 1 : k; };
  const before = (L, k) => (k > 0 ? L.days[k - 1] : { v: 0, i: 1, g: 0 });

  // the return over a window, deposits left out
  const ret = (L, k0 = 0, k1 = L.days.length - 1) => L.days[k1].i / before(L, k0).i - 1;
  const gain = (L, k0 = 0, k1 = L.days.length - 1) => L.days[k1].g - before(L, k0).g;

  // the deepest fall from a peak, measured on the index so a sale isn't a fall
  function drawdown(L, k0 = 0) {
    let peak = before(L, k0).i, at = L.days[Math.max(0, k0 - 1)].d, worst = { x: 0, from: at, to: at }; const path = [];
    for (let k = k0; k < L.days.length; k++) { const { i, d } = L.days[k]; if (i > peak) { peak = i; at = d; } const x = i / peak - 1; path.push(x); if (x < worst.x) worst = { x, from: at, to: d }; }
    return Object.assign(worst, { path });
  }

  // what each company added in the window, sold ones included: they add up to gain()
  function byCompany(L, k0 = 0) {
    return L.isins.map((i) => {
      let x = 0; const e = L.days.length - 1;
      x += (L.Q[i][e] || 0) * (L.P[i][e] || 0); if (k0 > 0) x -= (L.Q[i][k0 - 1] || 0) * (L.P[i][k0 - 1] || 0);
      for (let k = k0; k <= e; k++) { for (const t of L.byDay[k]) if (t.isin === i) x -= t.qty * t.price; for (const v of L.divs[k]) if (v.isin === i) x += v.nok; }
      return { isin: i, nok: x, held: (L.Q[i][e] || 0) > NIL, was: k0 > 0 && (L.Q[i][k0 - 1] || 0) > NIL, traded: L.byDay.slice(k0).some((a) => a.some((t) => t.isin === i)) };
    }).filter((c) => c.held || c.was || c.traded);
  }

  /* an index beside it, from day k0. levels { date: level }. `i` = its own path, 1 at that day's close; `v` = the same money in it:
     what the portfolio was worth that day, and the same deposits and withdrawals after it */
  function against(L, levels, k0 = 0) {
    const ds = Object.keys(levels).sort(); if (!ds.length) return null;
    let j = 0, last = null, l0 = null, u = 0; const i = [], v = [];
    L.days.forEach(({ d, b, s, v: val }, k) => {
      while (j < ds.length && ds[j] <= d) last = levels[ds[j++]];
      if (last == null || k < k0) { i.push(null); v.push(null); return; }
      if (l0 == null) { l0 = last; u = (k === 0 && !L.opening ? b - s : val) / last; } else u += (b - s) / last;
      i.push(last / l0); v.push(u * last);
    });
    return { i, v, last: ds[ds.length - 1] };
  }

  // by calendar month: the portfolio's return and the index's, only for months in which something was held
  function months(L, A) {
    const M = new Map();
    L.days.forEach((x, k) => {
      const m = x.d.slice(0, 7), o = M.get(m) || { m, r: 1, x: A ? 1 : null }; M.set(m, o); o.r *= 1 + x.r;
      if (A) { const a = A.i[k], b = k ? A.i[k - 1] : 1; if (a == null || b == null) o.x = o.x === 1 ? null : o.x; else o.x = (o.x ?? 1) * (a / b); }
    });
    return [...M.values()].map((o) => ({ m: o.m, r: o.r - 1, x: o.x == null ? null : o.x - 1 }));
  }

  root.PortfolioLedger = { build, from, ret, gain, drawdown, byCompany, against, months };
})(typeof window !== 'undefined' ? window : this);
