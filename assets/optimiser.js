/* optimiser.js — the best mix of shares for a given view of returns and risk (2026-12-27). The same algorithm, step for step, as the nightly
   job's worldintel/portfolio/optimise.py in ENEXT; research/portfolio/same_answer.py holds the two against each other.

     maximise   w·mu − gamma/2 · w'Sw − Σ cost |w − start| − Σ borrow · shorts
     subject to Σw = 1 (cash is one of the assets, last), lo ≤ w ≤ hi, all shorts together ≤ maxShort, sold in all ≤ maxSell

   Alternating directions: a quadratic step with the sum exact, and a step per company that settles its cost, borrowing cost and limits. The one
   heavy step (an inverse) is done once per set of companies, so a slider costs a few milliseconds. No data in here. */
(function (root) {
  'use strict';
  const F = Float64Array;

  function inverse(A, n) {                                                     // symmetric and positive: Gauss-Jordan on a copy
    const a = F.from(A), b = new F(n * n); for (let i = 0; i < n; i++) b[i * n + i] = 1;
    for (let c = 0; c < n; c++) {
      let p = c; for (let r = c + 1; r < n; r++) if (Math.abs(a[r * n + c]) > Math.abs(a[p * n + c])) p = r;
      if (p !== c) for (let k = 0; k < n; k++) { let t = a[c * n + k]; a[c * n + k] = a[p * n + k]; a[p * n + k] = t; t = b[c * n + k]; b[c * n + k] = b[p * n + k]; b[p * n + k] = t; }
      const d = 1 / a[c * n + c]; for (let k = 0; k < n; k++) { a[c * n + k] *= d; b[c * n + k] *= d; }
      for (let r = 0; r < n; r++) { if (r === c) continue; const f = a[r * n + c]; if (f === 0) continue; for (let k = 0; k < n; k++) { a[r * n + k] -= f * a[c * n + k]; b[r * n + k] -= f * b[c * n + k]; } }
    }
    return b;
  }
  const median = (v) => { const s = [...v].sort((a, b) => a - b), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };

  function prepare(S, n) {
    const d = []; let top = 0; for (let i = 0; i < n; i++) { const v = S[i * n + i]; if (v > 0) d.push(v); if (v > top) top = v; }
    const pull = .6 * Math.sqrt(median(d) * top), A = F.from(S); for (let i = 0; i < n; i++) A[i * n + i] += pull;
    const M = inverse(A, n), one = new F(n); let tot = 0; for (let i = 0; i < n; i++) { let s = 0; for (let j = 0; j < n; j++) s += M[i * n + j]; one[i] = s; tot += s; }
    return { M, pull, one, tot };
  }

  /* per company: min cost|z − start| + dear·max(start − z, 0) + borrow·max(−z, 0) + rho/2 (z − v)² on [lo, hi]; three stretches between 0 and the
     start, the best one wins. dear is what selling costs on top, used to keep the sales within a limit */
  function settle(v, rho, cost, start, borrow, lo, hi, dear) {
    const a = Math.min(start, 0), b = Math.max(start, 0); let best = Infinity, out = v;
    for (let s = 0; s < 3; s++) {
      const left = s === 0 ? lo : s === 1 ? Math.max(a, lo) : Math.max(b, lo), right = s === 0 ? Math.min(a, hi) : s === 1 ? Math.min(b, hi) : hi; if (right < left) continue;
      const mid = (left + right) / 2, slope = (mid >= start ? cost : -(cost + dear)) - (mid < 0 ? borrow : 0), z = Math.min(right, Math.max(left, v - slope / rho)), f = cost * Math.abs(z - start) + dear * Math.max(start - z, 0) + borrow * Math.max(-z, 0) + rho / 2 * (z - v) * (z - v);
      if (f < best - 1e-15) { best = f; out = z; }
    }
    return out;
  }

  function solve(p, gamma, lo, hi, borrow, z, u, ready, dear = 0) {
    const n = p.n, { M, pull, one, tot } = ready, rho = gamma * pull, q = new F(n), x = new F(n); z = z ? F.from(z) : F.from(p.start, (s, i) => Math.min(hi[i], Math.max(lo[i], s))); u = u ? F.from(u) : new F(n); let k = 0;
    for (; k < 1500; k++) {
      for (let i = 0; i < n; i++) q[i] = p.mu[i] / gamma + pull * (z[i] - u[i]);
      let sum = 0; for (let i = 0; i < n; i++) { let s = 0; const o = i * n; for (let j = 0; j < n; j++) s += M[o + j] * q[j]; x[i] = s; sum += s; }
      const lift = (1 - sum) / tot; let step = 0, gap = 0;
      for (let i = 0; i < n; i++) { x[i] += one[i] * lift; const h = 1.6 * x[i] - .6 * z[i], nz = settle(h + u[i], rho, p.cost[i], p.start[i], borrow[i], lo[i], hi[i], i === p.cash ? 0 : dear); step = Math.max(step, Math.abs(nz - z[i])); gap = Math.max(gap, Math.abs(x[i] - nz)); z[i] = nz; u[i] += h - nz; }
      if (k % 10 === 9 && step < 2e-6 && gap < 2e-5) break;
    }
    return { z, u };
  }

  function variance(w, S, n) { let v = 0; for (let i = 0; i < n; i++) { if (!w[i]) continue; let s = 0; const o = i * n; for (let j = 0; j < n; j++) s += S[o + j] * w[j]; v += w[i] * s; } return v; }

  /* p: { n, mu, S, lo, hi, cost, start, borrow, risk | gamma, maxShort, maxSell, minSize, minTrade, cash }. p.ready keeps the heavy step between calls. */
  function best(p, guess) {
    const n = p.n, keep = new Uint8Array(n).fill(1), stay = new Uint8Array(n), ready = p.ready || (p.ready = prepare(p.S, n)); let z = null, u = null, more = 0, dear = 0, at = guess;
    const one = (g) => {                                                       // one caution; shorts past their ceiling make borrowing dearer until they just fit
      const lo = F.from(p.lo, (v, i) => stay[i] ? p.start[i] : keep[i] ? v : 0), hi = F.from(p.hi, (v, i) => stay[i] ? p.start[i] : keep[i] ? v : 0), top = p.maxShort;
      const go = (extra) => { ({ z, u } = solve(p, g, lo, hi, F.from(p.borrow, (v) => v + extra), z, u, ready, dear)); let s = 0; for (let i = 0; i < n; i++) if (z[i] < 0) s -= z[i]; return s; };
      if (top == null) { go(0); return z; }
      if (more > 0 && Math.abs(go(more) - top) <= .004) return z;
      if (go(0) <= top + .002) { more = 0; return z; }
      let a = 0, b = more || .01; while (go(b) > top && b < 1) { a = b; b *= 2; }
      for (let r = 0; r < 12; r++) { more = (a + b) / 2; const s = go(more); if (Math.abs(s - top) <= .004) return z; if (s > top) a = more; else b = more; }
      more = b; go(b); return z;
    };
    const atRisk = () => {                                                     // the least caution that keeps the risk at or under the limit
      if (p.gamma != null) { at = p.gamma; return one(p.gamma); }
      const L = Math.log(.3), H = Math.log(300); let a = L, b = H, ra = null, rb = null, g = Math.log(at || 6), w;
      for (let k = 0; k < 14; k++) {
        u = null; w = one(Math.exp(g)); const r = Math.sqrt(variance(w, p.S, n)) - p.risk; at = Math.exp(g); if (Math.abs(r) < .0007 || (g <= L + 1e-9 && r < 0)) break;
        if (r > 0) { a = g; ra = r; } else { b = g; rb = r; }
        if (ra == null) g = Math.max(L, g - (k ? 1 : .5) - .3 * k); else if (rb == null) g = Math.min(H, g + .5 + .3 * k); else g = a + (b - a) * Math.min(.85, Math.max(.15, ra / (ra - rb)));
      }
      return w;
    };
    const sold = (w) => { let s = 0; for (let i = 0; i < n; i++) if (i !== p.cash && p.start[i] > w[i]) s += p.start[i] - w[i]; return s; };
    const within = () => {                                                     // sales past their limit make every sale dearer until they just fit: what is left is the sales worth most
      let w = atRisk(); const top = p.maxSell; if (top == null) return w; if (sold(w) <= top + .003 && dear === 0) return w;
      let a = 0, b = Math.max(dear, .01); for (;;) { dear = b; w = atRisk(); if (sold(w) <= top + .003 || b > 2) break; a = b; b *= 2.5; }
      for (let r = 0; r < 9; r++) { if (Math.abs(sold(w) - top) <= .006) break; dear = (a + b) / 2; w = atRisk(); if (sold(w) > top) a = dear; else b = dear; }
      if (sold(w) > top + .006) { dear = b; w = atRisk(); } return w;
    };
    let w = within();
    while (p.minSize > 0 || p.minTrade > 0) {                                  // new or changed positions under the smallest size go, smallest first; an old one left alone may stay
      const small = [], tiny = [], move = (i) => Math.abs(w[i] - p.start[i]), half = (L, by) => L.sort((i, j) => by(i) - by(j) || i - j).slice(0, Math.max(1, (L.length + 1) >> 1));
      for (let i = 0; i < n; i++) { const v = Math.abs(w[i]); if (i !== p.cash && keep[i] && !stay[i] && !(p.fixed && p.fixed[i]) && v > 1e-6 && v < p.minSize && move(i) > 1e-4) small.push(i); }
      if (small.length) half(small, (i) => Math.abs(w[i])).forEach((i) => { keep[i] = 0; });
      else { for (let i = 0; i < n; i++) if (i !== p.cash && !stay[i] && !(p.fixed && p.fixed[i]) && move(i) > 1e-4 && move(i) < p.minTrade) tiny.push(i); half(tiny, move).forEach((i) => { stay[i] = 1; }); }      // a trade so small that its fee eats it is not made
      if (!small.length && !tiny.length) break; z = u = null; more = 0; w = within();
    }
    w = F.from(w, (v) => Math.abs(v) < 1e-6 ? 0 : v); let s = 0; for (const v of w) s += v; for (let i = 0; i < n; i++) w[i] /= s;
    if (p.minTrade > 0) {                                                      // what isn't traded is exactly what one has; the rest shares what is left
      const near = w.map((v, i) => i !== p.cash && Math.abs(v - p.start[i]) < p.minTrade ? 1 : 0); let rest = 1, have = 0; for (let i = 0; i < n; i++) if (near[i]) { w[i] = p.start[i]; rest -= w[i]; } else have += w[i];
      if (have > 1e-9) { for (let i = 0; i < n; i++) if (!near[i]) w[i] *= rest / have; } else if (p.cash != null) w[p.cash] = rest;
    }
    return { w, gamma: at };
  }

  /* a year's covariance between the companies in C, from the document's four movers, industries and pairs; cash last, without risk */
  function covariance(B, C, cash) {
    const n = C.length, N = n + (cash ? 1 : 0), S = new F(N * N), v = Object.fromEntries(B.groups.map((g) => [g.n, g.v])), at = new Map(C.map((c, i) => [c.i, i])), f = B.ff, K = f.length, BF = C.map((c) => f.map((_, k) => { let s = 0; for (let j = 0; j < K; j++) s += c.b[j] * f[j][k]; return s; }));
    for (let i = 0; i < n; i++) for (let j = i; j < n; j++) { let s = 0; for (let k = 0; k < K; k++) s += BF[i][k] * C[j].b[k]; if (C[i].g === C[j].g && v[C[i].g] != null) s += C[i].gl * C[j].gl * v[C[i].g]; if (i === j) s += C[i].own; S[i * N + j] = S[j * N + i] = s; }
    for (const [a, b, x] of B.pairs) { const i = at.get(a), j = at.get(b); if (i != null && j != null) { S[i * N + j] += x; S[j * N + i] += x; } }
    return S;
  }

  /* what a trade costs an account of a certain size at a certain broker, as worldintel/portfolio/account.py. a: { least, rate, total, ask } */
  const feeOf = (a, amount) => amount > 0 ? Math.max(a.least, a.rate * amount) : 0;
  function account(B, P, a) {
    const u = B.account, r = B.rules, n = P.cash; P.C.forEach((c, i) => { P.cost[i] = r.lazy * (c.cost - r.fee + Math.max(a.rate, a.least / (u.usual * a.total))); if (a.ask && !c.ask && !P.fixed[i]) P.hi[i] = Math.min(P.hi[i], Math.max(P.start[i], 0)); });
    P.minTrade = a.least / u.waste / a.total; if (a.ask) P.mu[n] = -B.rf / 100; return P;                    // cash in an aksjesparekonto earns nothing
  }
  /* the orders from what one owns ({isin: number of shares}) to a mix, in whole shares: sales first, never more bought than the sales and the cash can pay. price(c): the same
     price as the one the weights were made with, or a share nobody trades would look traded */
  function orders(B, shares, cash, w, a, price = (c) => c.px) {
    const by = new Map(B.companies.map((c) => [c.i, c])), value = {}; let total = cash; for (const i in shares) { const c = by.get(i); if (c && price(c) && shares[i] > 0) { value[i] = shares[i] * price(c); total += value[i]; } } const out = [];
    for (const i of new Set([...Object.keys(value), ...Object.keys(w)])) {
      const c = by.get(i), from = value[i] || 0, to = (w[i] || 0) * total; if (!c || !price(c) || Math.abs(to - from) < 1e-5 * total || (!c.buy && value[i] && to >= from) || to < 0) continue;
      const n = to <= 0 ? shares[i] || 0 : Math.round(Math.abs(to - from) / price(c)); if (n) out.push({ c, px: price(c), sell: to < from, n, all: to <= 0, of: from / total, to: to / total });
    }
    const cost = (o) => { o.amount = o.n * o.px; o.fee = feeOf(a, o.amount); o.gap = o.amount * (o.c.cost - B.rules.fee); }; out.forEach(cost); const room = cash + out.reduce((s, o) => s + (o.sell ? o.amount - o.fee : 0), 0);
    for (let k = 0; k < 400; k++) { const buys = out.filter((o) => !o.sell && o.n > 0); if (!buys.length || buys.reduce((s, o) => s + o.amount + o.fee, 0) <= room) break; const o = buys.reduce((x, y) => y.amount > x.amount ? y : x); o.n -= 1; cost(o); }
    const L = out.filter((o) => o.n > 0).sort((x, y) => (y.sell - x.sell) || y.amount - x.amount); return { total, orders: L, fees: L.reduce((s, o) => s + o.fee, 0), gap: L.reduce((s, o) => s + o.gap, 0), left: room - L.reduce((s, o) => s + (o.sell ? 0 : o.amount + o.fee), 0) };
  }

  /* the optimiser's inputs from the document. o: held {isin: weight}, shorts, most, least, borrow, shortAll, risk, never (Set), keep (Set: hold as it is), mu(c), account (above) */
  function problem(B, o = {}) {
    const r = B.rules, held = o.held || {}, C = B.companies.filter((c) => c.buy || Math.abs(held[c.i] || 0) > 1e-9), n = C.length, N = n + 1, most = o.most ?? r.most, mu = o.mu || ((c) => c.mu), P = { C, n: N, cash: n, mu: new F(N), S: covariance(B, C, true), lo: new F(N), hi: new F(N), cost: new F(N), start: new F(N), borrow: new F(N), fixed: new Uint8Array(N), risk: o.risk ?? Math.sqrt(B.ff[0][0]), maxShort: o.shorts ? o.shortAll ?? r.short_all : null, maxSell: o.maxSell ?? null, minSize: o.least ?? r.least };
    let rest = 1; C.forEach((c, i) => {
      const w = held[c.i] || 0, no = o.never && o.never.has(c.i), fix = o.keep && o.keep.has(c.i); rest -= w; P.mu[i] = (mu(c) - B.rf) / 100; P.start[i] = w; P.cost[i] = (o.lazy ?? r.lazy) * c.cost; P.borrow[i] = o.borrow ?? r.borrow; P.fixed[i] = fix ? 1 : 0;
      P.lo[i] = fix ? w : o.shorts && c.short && !no ? -r.short_each : 0; P.hi[i] = fix ? w : no || !c.buy ? 0 : most; if (!o.shorts && !fix) P.lo[i] = Math.min(P.lo[i], Math.min(w, 0));
    });
    P.hi[n] = 1; P.start[n] = rest; return o.account && B.account ? account(B, P, o.account) : P;
  }

  root.Optimiser = { best, problem, covariance, variance, prepare, settle, solve, orders, feeOf };
})(typeof window === 'undefined' ? this : window);
