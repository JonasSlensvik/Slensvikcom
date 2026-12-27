/* The portfolio's arithmetic against cases worked out by hand. Run from the repo's root:
   /System/Library/Frameworks/JavaScriptCore.framework/Versions/Current/Helpers/jsc assets/portfolio-ledger.js test/portfolio-ledger-test.js */
const PL = this.PortfolioLedger; let bad = 0, n = 0;
const near = (what, got, want, tol = 1e-9) => { n++; if (!(Math.abs(got - want) <= tol)) { bad++; print(`FAIL ${what}: got ${got}, want ${want}`); } };
const is = (what, got, want) => { n++; if (JSON.stringify(got) !== JSON.stringify(want)) { bad++; print(`FAIL ${what}: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`); } };
const D = ['2026-01-05', '2026-01-06', '2026-01-07', '2026-01-08', '2026-01-09'], px = (...v) => v.map((p, k) => [D[k], p]);
const B = (isin, k, qty, price) => ({ isin, date: typeof k === 'number' ? D[k] : k, qty, price });

{ // one purchase, 100 → 110: +10 %, and a deposit that buys at the day's price changes nothing
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('A', 1, 90, 110)], closes: { A: px(100, 110, 110, 121, 121) } });
  near('deposit is not a gain', PL.ret(L, 0, 1), 0.10); near('time-weighted', PL.ret(L), 0.21); near('kroner', PL.gain(L), 10 * 21 + 90 * 11);
  near('value', L.days[4].v, 12100);
}
{ // bought in the morning at 100, sold the same day at 104, beside a share that stood still: 40 kr on the 2,000 at work
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('B', 1, 10, 100), B('B', 1, -10, 104)], closes: { A: px(100, 100, 100, 100, 100), B: px(100, 103, 103, 103, 103) } });
  near('day trade, kroner', PL.gain(L), 40); near('day trade, return', PL.ret(L), 0.02);
}
{ // sold at 90 in the morning, closed at 80: what counts is the price it was sold at
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('A', 1, -5, 90)], closes: { A: px(100, 80, 80, 80, 80) } });
  near('sale at its price', PL.ret(L, 1, 1), -0.15); near('kroner', PL.gain(L), -150);
}
{ // a sale is not a loss: no drawdown, the value halves
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('A', 2, -5, 120)], closes: { A: px(100, 110, 120, 120, 120) } });
  near('no drawdown', PL.drawdown(L).x, 0); near('value after the sale', L.days[2].v, 600); near('gain', PL.gain(L), 200); near('return', PL.ret(L), 0.2);
}
{ // a position sold since keeps its history and its share of the result
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('B', 0, 10, 100), B('A', 2, -10, 130)], closes: { A: px(100, 120, 130, 90, 80), B: px(100, 100, 100, 100, 100) } });
  near('value while both were held', L.days[1].v, 2200); const c = PL.byCompany(L); near('sold share’s part', c.find((x) => x.isin === 'A').nok, 300); near('parts add up', c.reduce((t, x) => t + x.nok, 0), PL.gain(L));
  is('a window after the sale leaves it out', PL.byCompany(L, 3).map((x) => x.isin), ['B']);
}
{ // dividends count on the ex-date, on the shares held before it
  const L = PL.build({ tx: [B('A', 0, 10, 100)], closes: { A: px(100, 100, 95, 95, 95) }, dividends: [{ isin: 'A', date: D[2], nok: 50 }] });
  near('ex-dividend fall made good', PL.ret(L), 0); near('kroner', PL.gain(L), 0); near('no drawdown either', PL.drawdown(L).x, 0, 1e-12);
}
{ // a Saturday trade counts on Monday; a company we have no price for keeps what was paid; one that trades rarely keeps its last price
  const L = PL.build({ tx: [B('A', 0, 1, 100), B('A', '2026-01-10', 1, 100), B('Z', 1, 2, 50)], closes: { A: [...px(100, 100, 100, 100, 100), ['2026-01-12', 110]], Z: [[D[3], 60]] } });
  is('axis', L.end, '2026-01-12'); near('Saturday', L.days[5].b, 100); near('before Z trades', L.days[2].v, 200); near('after', L.days[5].v, 220 + 120);
}
{ // bought before our prices begin: the kroner count from the purchase, the percentage from the first price
  const L = PL.build({ tx: [B('A', '2025-06-01', 10, 50)], closes: { A: px(100, 110, 110, 110, 110) } });
  is('opening', L.opening, true); near('percentage', PL.ret(L), 0.10); near('kroner', PL.gain(L), 600);
}
{ // everything sold, then back in: the days without shares add nothing
  const L = PL.build({ tx: [B('A', 0, 1, 100), B('A', 1, -1, 110), B('A', 3, 1, 200)], closes: { A: px(100, 110, 150, 200, 220) } });
  near('out of the market', PL.ret(L), 1.1 * 1.1 - 1); near('kroner', PL.gain(L), 30);
}
{ // the index beside it: its own path, and the same money in it on the same days
  const L = PL.build({ tx: [B('A', 0, 10, 100), B('A', 2, 10, 100)], closes: { A: px(100, 100, 100, 100, 100) } });
  const A = PL.against(L, { [D[0]]: 1000, [D[1]]: 1100, [D[2]]: 1100, [D[4]]: 1210 });
  near('its path', A.i[4], 1.21); near('the same money', A.v[4], 1000 * 1.21 + 1000 * 1.1); near('a missing day keeps the last level', A.i[3], 1.1);
  const W = PL.against(L, { [D[0]]: 1000, [D[1]]: 1100, [D[2]]: 1100, [D[4]]: 1210 }, 1); near('from the second day', W.v[4], 1000 * 1.1 + 1000 * 1.1); is('nothing before it', W.v[0], null);
  const m = PL.months(L, A); is('one month', m.length, 1); near('month, index', m[0].x, 0.21);
}
{ // today's live price adds a day
  const L = PL.build({ tx: [B('A', 0, 10, 100)], closes: { A: px(100, 110, 110, 110, 110) }, now: { A: 121 }, nowDate: '2026-01-12' });
  near('live', PL.ret(L), 0.21); is('its date', L.end, '2026-01-12');
}
{ // invariants on random trading: the gain is the identity, the parts add up, a month's returns multiply to the whole
  let seed = 7; const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  for (let run = 0; run < 200; run++) {
    const days = Array.from({ length: 60 }, (_, k) => new Date(Date.UTC(2026, 0, 5) + k * 864e5).toISOString().slice(0, 10)), closes = {}, tx = [], held = {}, dividends = [];
    for (const i of ['A', 'B', 'C']) { let p = 100; closes[i] = days.filter(() => rnd() > 0.1).map((d) => [d, (p *= 0.97 + rnd() * 0.06)]); held[i] = 0; }
    for (const [k, d] of days.entries()) for (const i of ['A', 'B', 'C']) {
      if (rnd() < 0.08 && held[i] > 0) dividends.push({ isin: i, date: d, nok: held[i] * 2 });
      if (rnd() < 0.1 || (k === 0 && i === 'A')) { const q = Math.ceil(rnd() * 50); tx.push({ isin: i, date: d, qty: q, price: 90 + rnd() * 20 }); held[i] += q; } else if (rnd() < 0.05 && held[i] > 0) { const q = Math.ceil(rnd() * held[i]); tx.push({ isin: i, date: d, qty: -q, price: 90 + rnd() * 20 }); held[i] -= q; }
    }
    const L = PL.build({ tx, closes, dividends }), e = L.days[L.days.length - 1], paid = tx.reduce((t, x) => t + x.qty * x.price, 0), dv = dividends.reduce((t, x) => t + x.nok, 0);
    near('identity', PL.gain(L), e.v + dv - paid, 1e-6); near('parts', PL.byCompany(L).reduce((t, x) => t + x.nok, 0), PL.gain(L), 1e-6);
    const k = 20 + Math.floor(rnd() * 20); near('parts of a window', PL.byCompany(L, k).reduce((t, x) => t + x.nok, 0), PL.gain(L, k), 1e-6);
    near('months', PL.months(L).reduce((t, m) => t * (1 + m.r), 1) - 1, PL.ret(L), 1e-9);
  }
}
print(bad ? `${bad} of ${n} FAILED` : `all ${n} pass`);
