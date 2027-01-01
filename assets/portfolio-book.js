/* portfolio-book.js — the part of the portfolio page that knows the companies (2026-12-27, ENEXT T-105). It turns what the radar and the
   dossiers know about each holding into kroner for this portfolio:
     The reports ahead        what an ordinary report day is worth either way: the move the radar expects (stock_overview_now
                              .next_move) × the holding, with the share's own last twelve report days as dots
     What your profits ride on  your share of next year's profits (shares × the analysts' EPS), and what oil, gas, rates … do to it
                              through our company models (INTEL.driverEps, the dossier's own arithmetic), with sliders
     Since they last reported  api.report_evidence: the lines of the dossier's "Since the last report", one row a holding. Facts, no
                              total: the sum is graded in March 2027 before a page may show it (ENEXT docs/event-radar.md)
   plus the facts on each desk card (Book.card), the notes beside them (Book.notes) and the sectors (Book.sector).
   It shares the page's globals: positions, marketData, ticker, holdingDayPct, priceHistory, divStats, renderDesk, lazyRender. */
(function () {
  'use strict';
  const I = window.INTEL, $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 0) => !fin(v) ? '—' : (+(+v).toFixed(dp) < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1) => (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const round2 = (v) => { const a = Math.abs(v), p = a >= 10000 ? 100 : a >= 1000 ? 10 : 1; return Math.round(v / p) * p; };      // 4,861 → 4,860: it is an estimate
  const kr = (v) => (v < 0 ? '−' : '') + 'NOK ' + num(Math.abs(round2(v))), krs = (v) => (v > 0 ? '+' : v < 0 ? '−' : '±') + 'NOK ' + num(Math.abs(round2(v)));
  const kshort = (v) => { const a = Math.abs(v); return a >= 1e6 ? num(a / 1e6, 1) + 'm' : a >= 1e4 ? num(a / 1e3) + 'k' : a >= 1e3 ? num(a / 1e3, 1) + 'k' : num(a); };
  const tight = (t) => t.replace(/NOK (?=\d)/g, 'NOK\u00a0').replace(/(\d) %/g, '$1\u00a0%');      // a number never parts from its unit at a line's end
  const day = (iso, o = { day: 'numeric', month: 'short' }) => new Date(iso + 'T12:00:00Z').toLocaleDateString('en-GB', Object.assign({ timeZone: 'UTC' }, o));
  const LONG = { weekday: 'long', day: 'numeric', month: 'long' };
  const today = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date());
  const until = (iso) => Math.round((Date.parse(iso) - Date.parse(today())) / 864e5);
  const list = (a) => a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1];
  const href = (isin) => 'dossier.html?isin=' + encodeURIComponent(isin);
  const B = { key: null, ready: false, fc: new Map(), lg: new Map(), ov: new Map(), mod: new Map(), past: new Map(), ev: new Map(), radar: new Map(), rd: new Map(), shock: {} };

  const CSS = `
  .bk-say { font-family: var(--sans); font-size: 16.5px; line-height: 1.55; color: var(--text2); max-width: 86ch; margin: 0 0 14px; } .bk-say b { color: var(--text1); font-weight: 600; } .bk-say em { font-style: normal; font-weight: 600; color: var(--amber); }
  .bk-key { display: flex; flex-wrap: wrap; gap: 6px 20px; margin-top: 10px; font-family: var(--mono); font-size: 11px; color: var(--text3); } .bk-key i { display: inline-block; vertical-align: -1px; margin-right: 7px; }
  .bk-plot { position: relative; } .bk-plot svg { display: block; width: 100%; height: auto; overflow: visible; } .bk-plot text { font-family: var(--mono); } .bk-plot .col { cursor: pointer; } .bk-plot .col .hit { fill: transparent; } .bk-plot .col:hover .hit, .bk-plot .col:focus-visible .hit { fill: rgba(255,255,255,.045); } .bk-plot .col:focus { outline: none; }
  .bk-tip { position: absolute; z-index: 6; pointer-events: none; background: rgba(9,13,21,.97); border: 1px solid var(--border2); border-radius: 8px; padding: 9px 12px; font-family: var(--mono); font-size: 11.5px; line-height: 1.6; color: var(--text2); box-shadow: 0 12px 34px rgba(0,0,0,.5); max-width: 330px; } .bk-tip[hidden] { display: none; } .bk-tip b { color: var(--text1); }
  .bk-ar { display: grid; grid-template-columns: 78px minmax(0, 1fr) 74px; gap: 10px; align-items: center; padding: 6px 0; border-top: 1px solid var(--border); text-decoration: none; font-family: var(--mono); } .bk-ar span { font-size: 11px; color: var(--text3); } .bk-ar b { display: block; font-size: 13px; color: var(--text1); font-weight: 600; } .bk-ar .r { text-align: right; } .bk-ar svg { width: 100%; height: 30px; }
  .bk-rides { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1.25fr); gap: 28px; } .bk-big { font-family: var(--sans); font-weight: 700; font-size: clamp(30px, 4.4vw, 46px); letter-spacing: -.02em; color: var(--text1); line-height: 1.05; font-variant-numeric: tabular-nums; } .bk-chg { font-family: var(--mono); font-size: 13px; margin: 7px 0 14px; color: var(--text3); min-height: 19px; } .bk-chg .up { color: var(--green); } .bk-chg .dn { color: var(--red); }
  .bk-stack { display: flex; gap: 2px; height: 46px; margin-bottom: 8px; } .bk-stack a { display: flex; align-items: center; justify-content: center; overflow: hidden; background: #2b5f86; color: #eaf4fb; font-family: var(--mono); font-size: 11px; font-weight: 600; text-decoration: none; border-radius: 3px; transition: width .18s; min-width: 0; } .bk-stack a.no { background: #263042; color: var(--text2); } .bk-stack a:hover { filter: brightness(1.25); }
  .bk-note { font-size: 12.5px; line-height: 1.6; color: var(--text3); margin-top: 10px; } .bk-note b { color: var(--text2); font-weight: 600; }
  .bk-dr { display: grid; grid-template-columns: 150px minmax(80px, 1fr) 62px 104px; gap: 4px 14px; align-items: center; padding: 9px 0; border-top: 1px solid var(--border); font-family: var(--mono); font-size: 12px; } .bk-dr:first-child { border-top: 0; } .bk-dr .nm { color: var(--text1); } .bk-dr .nm small { display: block; font-size: 10.5px; color: var(--text3); margin-top: 2px; } .bk-dr .mv { text-align: right; color: var(--text2); font-variant-numeric: tabular-nums; } .bk-dr .ef { text-align: right; font-weight: 600; color: var(--text1); font-variant-numeric: tabular-nums; } .bk-dr .ef small { display: block; font-weight: 400; font-size: 10.5px; color: var(--text3); } .bk-dr .ef.up { color: var(--green); } .bk-dr .ef.dn { color: var(--red); }
  .bk-month { margin: 0 0 4px; font-size: 14.5px; line-height: 1.6; color: var(--text2); } .bk-month b { font-weight: 600; } .bk-month .up { color: #43e097; } .bk-month .dn { color: #f06060; } .bk-own { margin-top: 14px; } .bk-own > summary { cursor: pointer; font-size: 12.5px; color: var(--ice); padding: 6px 0 10px; } .bk-seen { margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--border); font-size: 12.5px; line-height: 1.55; color: var(--text2); } .bk-seen b { font-family: var(--sans); font-weight: 600; font-size: 14px; color: var(--text1); } .bk-seen p { margin: 6px 0 0; } .bk-seen a { color: var(--ice); }
  .bk-dr input[type=range] { width: 100%; height: 28px; background: transparent; -webkit-appearance: none; appearance: none; cursor: pointer; margin: 0; } .bk-dr input::-webkit-slider-runnable-track { height: 4px; border-radius: 2px; background: linear-gradient(90deg, #3a4660 0 49.6%, var(--amber) 49.6% 50.4%, #3a4660 50.4%); } .bk-dr input::-webkit-slider-thumb { -webkit-appearance: none; width: 18px; height: 18px; margin-top: -7px; border-radius: 50%; background: var(--ice); border: 3px solid var(--bg1, #0b0f17); } .bk-dr input::-moz-range-track { height: 4px; border-radius: 2px; background: #3a4660; } .bk-dr input::-moz-range-thumb { width: 14px; height: 14px; border-radius: 50%; background: var(--ice); border: 2px solid #0b0f17; } .bk-dr input:focus-visible { outline: 2px solid var(--ice); outline-offset: 2px; border-radius: 6px; }
  .bk-reset { font-family: var(--mono); font-size: 11px; color: var(--text2); background: transparent; border: 1px solid var(--border2); border-radius: 6px; padding: 6px 11px; cursor: pointer; } .bk-reset:hover { color: var(--text1); border-color: var(--border3); } .bk-reset[hidden] { display: none; }
  .bk-tab { width: 100%; min-width: 760px; table-layout: fixed; border-collapse: separate; border-spacing: 2px; font-family: var(--mono); font-size: 11.5px; font-variant-numeric: tabular-nums; } .bk-tab th:first-child { width: 78px; } .bk-tab th { text-transform: none; letter-spacing: 0; white-space: normal; font-weight: 500; font-size: 10.5px; color: var(--text3); text-align: right; padding: 4px 9px 8px; vertical-align: bottom; line-height: 1.35; } .bk-tab th:first-child { text-align: left; } .bk-tab td { text-align: right; padding: 8px 9px; border-radius: 3px; background: rgba(255,255,255,.02); color: var(--text2); white-space: nowrap; }
  .bk-tab td:first-child { text-align: left; background: var(--bg1, #0b0f17); position: sticky; left: 0; z-index: 1; } .bk-tab td:first-child a { color: var(--text1); font-weight: 600; text-decoration: none; } .bk-tab td:first-child small { display: block; color: var(--text3); font-size: 10px; margin-top: 1px; } .bk-tab td small { color: inherit; opacity: .75; font-size: 10px; display: block; }
  .bk-tab .p { background: rgba(67,224,151,.13); color: #7eeab7; } .bk-tab .m { background: rgba(240,96,96,.14); color: #ff9c9c; } .bk-tab .n { color: var(--text4); }
  .bk-f { display: grid; grid-template-columns: 88px minmax(0, 1fr); gap: 4px 10px; font-size: 12px; line-height: 1.5; color: var(--text2); padding-top: 9px; border-top: 1px solid var(--border); } .bk-f dt { font-family: var(--mono); font-size: 10.5px; color: var(--text3); padding-top: 1px; } .bk-f dd { margin: 0; } .bk-f b { color: var(--text1); font-weight: 600; } .bk-f .up { color: var(--green); } .bk-f .dn { color: var(--red); } .bk-f .rk { color: var(--red); font-weight: 600; }
  .bk-lg { font-family: var(--mono); font-size: 12px; font-variant-numeric: tabular-nums; } .bk-lg .ax { position: relative; height: 18px; margin: 0 58px 2px 62px; font-size: 10.5px; color: var(--text3); } .bk-lg .ax span { position: absolute; transform: translateX(-50%); } .bk-lg a { display: grid; grid-template-columns: 52px minmax(0, 1fr) 48px; gap: 10px; align-items: center; height: 29px; text-decoration: none; color: var(--text2); border-radius: 4px; } .bk-lg a:hover { background: rgba(255,255,255,.045); } .bk-lg a b { color: var(--text1); font-weight: 600; } .bk-lg a > span { text-align: right; color: var(--text1); font-weight: 600; } .bk-lg a i { position: relative; display: block; height: 29px; } .bk-lg s { position: absolute; top: 0; bottom: 0; width: 1px; background: rgba(255,255,255,.07); } .bk-lg u { position: absolute; top: 13px; height: 3px; background: rgba(143,183,207,.5); } .bk-lg em { position: absolute; top: 8px; width: 13px; height: 13px; margin-left: -6.5px; border-radius: 50%; background: #4fc3f7; box-shadow: 0 0 9px rgba(79,195,247,.5); } .bk-lg em.o { width: 11px; height: 11px; top: 9px; margin-left: -5.5px; background: #0b0f17; border: 2px solid #8fb7cf; box-shadow: none; }
  .bk-nt { padding: 10px 0; border-top: 1px solid var(--border); font-size: 13px; line-height: 1.55; color: var(--text2); } .bk-nt:first-child { border-top: 0; padding-top: 2px; } .bk-nt b, .bk-nt a { color: var(--text1); font-weight: 600; text-decoration: none; } .bk-nt a:hover { text-decoration: underline; }
  @media (max-width: 900px) { .bk-rides { grid-template-columns: minmax(0, 1fr); gap: 18px; } }
  @media (max-width: 560px) { .bk-say { font-size: 15.5px; } .bk-dr { grid-template-columns: minmax(0, 1fr) 62px 96px; } .bk-dr input[type=range] { grid-column: 1 / -1; grid-row: 2; } }`;
  { const st = document.createElement('style'); st.textContent = CSS; document.head.appendChild(st); }

  function holdings() {
    const H = [...positions].map(([isin, p]) => { const price = marketData[isin]?.latestPrice, ov = B.ov.get(isin) || {}; return { isin, t: ticker(isin), name: I.niceName(ov.name || p.name || ticker(isin), ticker(isin)), q: p.netQty, avg: p.avgCost, price, value: price ? p.netQty * price : 0, ov }; }).filter((h) => h.value > 0);
    const tot = H.reduce((s, h) => s + h.value, 0) || 1; for (const h of H) h.w = h.value / tot;
    return H.sort((a, b) => b.value - a.value);
  }
  const A = (h, text) => `<a href="${href(h.isin)}">${esc(text || h.name)}</a>`;

  /* ── the reports ahead, in kroner ── */
  function aheadRows() {
    return holdings().map((h) => {
      const mv = +h.ov.next_move, d = h.ov.next_report; if (!fin(h.ov.next_move) || !d || until(d) < 0) return null;
      return { ...h, date: d, days: until(d), mv, nok: mv * h.value, past: (B.past.get(h.isin) || []).slice(0, 12).reverse().map((p) => ({ x: +p.x_1d, nok: +p.x_1d * h.value, q: `${p.period} ${p.fiscal_year}`, d: p.report_session })) };
    }).filter(Boolean).sort((a, b) => a.date < b.date ? -1 : a.date > b.date ? 1 : b.nok - a.nok);
  }
  const together = (rs) => Math.sqrt(rs.reduce((s, r) => s + r.nok * r.nok, 0));      // the moves are against the market, so they don't all go one way
  function ahead() {
    const sec = $('aheadSection'), box = $('aheadBox'); if (!sec || !box) return; const R = aheadRows(); sec.hidden = !R.length; if (!R.length) return;
    const by = new Map(); for (const r of R) by.set(r.date, [...(by.get(r.date) || []), r]);
    const top = [...by].sort((a, b) => together(b[1]) - together(a[1]))[0], n = R.length, one = top[1].length === 1;
    $('aheadSay').innerHTML = tight(`${n === 1 ? `${A(R[0])} reports on <b>${day(R[0].date, LONG)}</b>` : `<b>${n}</b> of your companies report between ${day(R[0].date, { day: 'numeric', month: 'long' })} and ${day(R[n - 1].date, { day: 'numeric', month: 'long' })}. Most is at stake on <em>${day(top[0], LONG)}</em>, when ${list(top[1].slice(0, 4).map((r) => esc(r.name)))} report${one ? 's' : ''}`}: an ordinary report day ${n === 1 || one ? 'moves your holding' : 'moves them together'} by <b>±${kr(together(top[1]))}</b>.`);
    const W = box.clientWidth, M = Math.max(...R.map((r) => Math.max(r.nok * 1.35, ...[...r.past.map((p) => Math.abs(p.nok))].sort((a, b) => a - b).slice(0, Math.ceil(r.past.length * 0.85)))));
    if (W < 700 || W / n < 58) return rowsAhead(box, R, M);
    const H = 330, T = 44, bot = H - 42, y0 = (T + bot) / 2, hh = (bot - T) / 2, L = 58, cw = (W - L) / n, bw = Math.min(58, cw * 0.56), Y = (v) => y0 - Math.max(-1, Math.min(1, v / M)) * hh;
    const step = [100, 200, 250, 500, 1000, 2000, 2500, 5000, 10000, 20000, 25000, 50000, 1e5, 2e5, 5e5, 1e6].find((s) => M / s <= 2.6) || M / 2;
    let s = `<svg viewBox="0 0 ${W} ${H}" role="group" aria-label="What each report could be worth to you"><defs><linearGradient id="bkU" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#43e097" stop-opacity=".5"/><stop offset="1" stop-color="#43e097" stop-opacity=".07"/></linearGradient><linearGradient id="bkD" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#f06060" stop-opacity=".07"/><stop offset="1" stop-color="#f06060" stop-opacity=".5"/></linearGradient></defs>`;
    for (let v = step; v <= M; v += step) for (const q of [v, -v]) s += `<line x1="${L}" x2="${W}" y1="${Y(q)}" y2="${Y(q)}" stroke="rgba(255,255,255,.055)"/><text x="${L - 10}" y="${Y(q) + 3.5}" text-anchor="end" font-size="10.5" fill="var(--text3)">${q > 0 ? '+' : '−'}${kshort(q)}</text>`;
    s += `<line x1="${L}" x2="${W}" y1="${y0}" y2="${y0}" stroke="rgba(255,255,255,.28)"/>`;
    R.forEach((r, k) => {
      const cx = L + cw * (k + 0.5), x = cx - bw / 2, m = r.past.length;
      s += `<a class="col" href="${href(r.isin)}" data-k="${k}" aria-label="${esc(r.t)}, ${day(r.date, LONG)}, plus or minus ${kr(r.nok)}"><rect class="hit" x="${L + cw * k + 2}" y="4" width="${cw - 4}" height="${bot - 2}" rx="6"/>` +
        `<rect x="${x}" y="${Y(r.nok)}" width="${bw}" height="${y0 - Y(r.nok)}" fill="url(#bkU)"/><rect x="${x}" y="${y0}" width="${bw}" height="${Y(-r.nok) - y0}" fill="url(#bkD)"/><line x1="${x}" x2="${x + bw}" y1="${Y(r.nok)}" y2="${Y(r.nok)}" stroke="#43e097" stroke-width="2.5"/><line x1="${x}" x2="${x + bw}" y1="${Y(-r.nok)}" y2="${Y(-r.nok)}" stroke="#f06060" stroke-width="2.5"/>` +
        r.past.map((p, j) => { const last = j === m - 1, px = x + 5 + (bw - 10) * (m > 1 ? j / (m - 1) : 0.5); return `<circle cx="${px.toFixed(1)}" cy="${Y(p.nok).toFixed(1)}" r="${last ? 4.2 : 2.6}" fill="${last ? '#f5a623' : 'rgba(232,238,247,.62)'}"${last ? ' stroke="#0b0f17" stroke-width="1.5"' : ''}/>`; }).join('') +
        `<text x="${cx}" y="18" text-anchor="middle" font-size="13" font-weight="600" fill="var(--text1)">${esc(r.t)}</text><text x="${cx}" y="33" text-anchor="middle" font-size="11" fill="var(--text2)">±${kshort(r.nok)}</text></a>`;
    });
    let k = 0; for (const [d, rs] of by) { const x1 = L + cw * k + 8, x2 = L + cw * (k + rs.length) - 8, txt = (x2 - x1) > 84 ? day(d, { weekday: 'short', day: 'numeric', month: 'short' }) : day(d); s += `<line x1="${x1}" x2="${x2}" y1="${bot + 12}" y2="${bot + 12}" stroke="rgba(245,166,35,.55)" stroke-width="2"/><text x="${(x1 + x2) / 2}" y="${bot + 29}" text-anchor="middle" font-size="11.5" fill="var(--text2)">${txt}</text>`; k += rs.length; }
    box.innerHTML = s + '</svg><div class="bk-tip" hidden></div>';
    const tip = box.querySelector('.bk-tip'), show = (a) => {
      const r = R[+a.dataset.k], l = r.past[r.past.length - 1], ups = r.past.filter((p) => p.x > 0).length, b = box.getBoundingClientRect(), c = a.querySelector('.hit').getBoundingClientRect();
      tip.innerHTML = `<b>${esc(r.name)}</b> · ${day(r.date, LONG)}<br>an ordinary report day: ±${num(r.mv * 100, 1)} % = ±${kr(r.nok)}${l ? `<br>last time (${esc(l.q)}): ${sg(l.x * 100)} % = ${krs(l.nok)}<br>rose on ${ups} of its last ${r.past.length} report days` : ''}${B.fc.has(r.isin) && fin(B.fc.get(r.isin).p_beat) ? `<br>chance of beating the analysts: <b>${Math.round(B.fc.get(r.isin).p_beat * 100)} %</b>` : ''}`;
      tip.hidden = false; const x = c.left - b.left + c.width + 8; tip.style.left = (x + tip.offsetWidth > b.width ? c.left - b.left - tip.offsetWidth - 8 : x) + 'px'; tip.style.top = '40px';
    };
    box.querySelectorAll('.col').forEach((a) => { a.addEventListener('pointerenter', () => show(a)); a.addEventListener('focus', () => show(a)); a.addEventListener('pointerleave', () => { tip.hidden = true; }); a.addEventListener('blur', () => { tip.hidden = true; }); });
  }
  function rowsAhead(box, R, M) {              // phones, and more than two dozen holdings: a row a report
    const X = (v) => 50 + Math.sign(v) * Math.sqrt(Math.min(1, Math.abs(v) / M)) * 48;      // by the square root: one big holding would flatten the rest
    box.innerHTML = R.map((r) => `<a class="bk-ar" href="${href(r.isin)}"><span><b>${esc(r.t)}</b>${day(r.date)}</span><svg viewBox="0 0 100 30" preserveAspectRatio="none" aria-hidden="true"><rect x="${X(-r.nok)}" y="7" width="${50 - X(-r.nok)}" height="16" fill="#f06060" opacity=".34"/><rect x="50" y="7" width="${X(r.nok) - 50}" height="16" fill="#43e097" opacity=".34"/><line x1="50" x2="50" y1="3" y2="27" stroke="rgba(255,255,255,.4)" vector-effect="non-scaling-stroke"/>${r.past.map((p, j) => `<line x1="${X(p.nok)}" x2="${X(p.nok)}" y1="${j === r.past.length - 1 ? 4 : 10}" y2="${j === r.past.length - 1 ? 26 : 20}" stroke="${j === r.past.length - 1 ? '#f5a623' : 'rgba(232,238,247,.6)'}" stroke-width="${j === r.past.length - 1 ? 3 : 1.5}" vector-effect="non-scaling-stroke"/>`).join('')}</svg><span class="r"><b>±${kshort(r.nok)}</b>±${num(r.mv * 100, 1)} %</span></a>`).join('');
  }

  /* ── what your profits ride on ── */
  const WHAT = { 'cmd.brent': ['Brent oil', 'USD', 1], 'cmd.ttf': ['Gas in Europe', 'EUR', 1], 'cmd.natgas': ['Gas in the US', 'USD', 2], 'nor.salmon': ['Salmon', 'NOK', 1], 'cmd.lme_al3m': ['Aluminium', 'USD', 0], 'cmd.alumina': ['Alumina', 'USD', 0], 'cmd.alprem_eu': ['EU aluminium premium', 'USD', 0],
    'fx.usdnok': ['The dollar', 'NOK', 2], 'fx.eurnok': ['The euro', 'NOK', 2], 'fx.usdnok+fx.usdbrl': ['The Brazilian real', 'NOK', 2], 'pol.no': ['Norges Bank’s rate', '%', 2], 'api.shipping_guidance+sh.bwet': ['Tanker rates', '', 0] };
  function profits() {
    const H = holdings().map((h) => { const eps = fin(h.ov.pe_fwd) && +h.ov.pe_fwd > 0 && fin(h.ov.price_nok) ? +h.ov.price_nok / +h.ov.pe_fwd : null, m = B.mod.get(h.isin), y = m && (m.years || []).slice(-1)[0]; return { ...h, eps, nok: eps == null ? 0 : eps * h.q, m: m && y && y.fy ? m : null, fy: y && y.fy }; });
    const G = new Map();
    for (const h of H) if (h.m && h.eps != null) for (const d of Object.values(h.m.drivers || {})) {
      const id = (d.series || []).join('+'), g = G.get(id) || { id, pp: d.unit === '%', what: WHAT[id] || [d.label, '', 1], latest: d.latest, parts: [] };
      g.parts.push({ h, one: I.driverEps(h.m, d, h.fy, 1) * h.q }); G.set(id, g);      // kroner for a move of 100 %, or one point
    }
    const D = [...G.values()].map((g) => ({ ...g, one: g.parts.reduce((s, p) => s + p.one, 0) })).map((g) => ({ ...g, std: Math.abs(g.one) * (g.pp ? 0.25 : 0.1) })).filter((g) => g.std > 0).sort((a, b) => b.std - a.std).slice(0, 6);
    return { H, D };
  }
  // the companies behind a driver, the largest effect first; one that both buys and sells it (Hydro, alumina) counts once, net
  function who(g) { const m = new Map(); for (const p of g.parts) m.set(p.h.t, (m.get(p.h.t) || 0) + p.one); const a = [...m].filter(([, v]) => Math.abs(v) > Math.abs(g.one) * 0.02).sort((x, y) => Math.abs(y[1]) - Math.abs(x[1])).map(([t]) => esc(t)); return a.length > 4 ? a.slice(0, 4).join(', ') + ' …' : list(a); }
  let P = null;
  function rides() {
    const sec = $('ridesSection'), box = $('ridesBox'); if (!sec || !box) return; P = profits(); const with_ = P.H.filter((h) => h.eps != null); sec.hidden = !with_.length; if (!with_.length) return;
    const base = with_.reduce((s, h) => s + h.nok, 0), val = with_.reduce((s, h) => s + h.value, 0), mod = with_.filter((h) => h.m), none = P.H.filter((h) => h.eps == null);
    box.innerHTML = `<div><div class="bk-big" id="bkNow"></div><div class="bk-chg" id="bkChg"></div><div class="bk-stack" id="bkStack">${with_.slice().sort((a, b) => b.nok - a.nok).map((h) => `<a href="${href(h.isin)}" class="${h.m ? '' : 'no'}" data-i="${h.isin}" title="${esc(h.name)}: ${kr(h.nok)}">${h.nok / base > 0.055 ? esc(h.t) : ''}</a>`).join('')}</div>
      <p class="bk-note">What the analysts expect your companies to earn next year, times the shares you own: <b>${num(base / val * 100, 1)} %</b> of what the shares cost today, or ${num(val / base, 1)} years of profits. ${mod.length ? `Blue: the ${mod.length === 1 ? 'one company' : mod.length + ' companies'} we have a model of, which the sliders move; the grey stay at the analysts’ numbers.` : ''}${none.length ? ` Not counted, for want of an estimate or a profit: ${list(none.map((h) => esc(h.t)))}.` : ''}</p></div>
      <div><div id="bkMonth"></div>${P.D.length ? '<details class="bk-own"><summary>Try your own prices</summary>' + P.D.map((g, k) => `<div class="bk-dr"><span class="nm">${esc(g.what[0])}<small>${who(g)}</small></span><input type="range" min="${g.pp ? -1.5 : -40}" max="${g.pp ? 1.5 : 40}" step="${g.pp ? 0.25 : 5}" value="0" data-k="${k}" aria-label="${esc(g.what[0])}: change in ${g.pp ? 'points' : 'per cent'}"><span class="mv" data-mv="${k}"></span><span class="ef" data-ef="${k}"></span></div>`).join('') + `<div style="display:flex;justify-content:flex-end;margin-top:10px"><button type="button" class="bk-reset" id="bkReset" hidden>Back to today’s prices</button></div></details>` : '<p class="bk-note">None of your companies has a model yet. The dossiers of Hydro, Aker BP, Mowi, Frontline and the banks show what one looks like.</p>'}</div>`;
    // what the past month did, worked out without a slider (assets/watch.js: the engine's cases, times the shares held; nothing leaves the page)
    if (window.Watch) { Watch.style(); const mine = P; Watch.month(with_.map((h) => ({ isin: h.isin, base: h.nok }))).then((m) => { const el = $('bkMonth'); if (!el || P !== mine) return; const top = m.parts.filter((p) => Math.abs(p.v) >= Math.max(1, .002 * m.base)).slice(0, 6);
      const seen = Watch.groups(m.cases).filter((g) => g.rank >= .9).slice(0, 5);
      el.innerHTML = (top.length ? `<p class="bk-month">The past month’s prices ${m.sum < 0 ? 'take' : 'add'} about <b class="${m.sum < 0 ? 'dn' : 'up'}">${kr(Math.abs(m.sum))}</b> ${m.sum < 0 ? 'off' : 'to'} your share of next year’s profits, ${num(Math.abs(m.sum) / m.base * 100, 1)} %${top.length > 1 ? `, most of it ${top[0].label}` : ''}.</p>${Watch.bars(top.map((p) => ({ label: p.label, chg: p.chg, v: p.v })), (v) => krs(v))}` : '<p class="bk-month">The past month’s prices have hardly touched what your companies should earn next year.</p>')
        + (seen.length ? `<div class="bk-seen"><b>Also seen around your companies</b>${seen.map((g) => `<p>${esc(g.seen)} <a href="dossier.html?isin=${g.who[0].isin}#secPhys">${esc(g.who.map((w) => w.n).join(', '))}</a></p>`).join('')}</div>` : ''); }).catch(() => {}); }
    B.shock = {}; paintRides();
    box.querySelectorAll('input[data-k]').forEach((el) => el.addEventListener('input', () => { B.shock[el.dataset.k] = +el.value; paintRides(); }));
    const rs = $('bkReset'); if (rs) rs.addEventListener('click', () => { B.shock = {}; box.querySelectorAll('input[data-k]').forEach((el) => { el.value = 0; }); paintRides(); });
  }
  function paintRides() {
    const with_ = P.H.filter((h) => h.eps != null), base = with_.reduce((s, h) => s + h.nok, 0), add = new Map(); let any = false;
    P.D.forEach((g, k) => {
      const v = B.shock[k] || 0, f = g.pp ? v : v / 100, one = g.one * f, mv = document.querySelector(`[data-mv="${k}"]`), ef = document.querySelector(`[data-ef="${k}"]`); if (v) any = true;
      for (const p of g.parts) add.set(p.h.isin, (add.get(p.h.isin) || 0) + p.one * f);
      const [, ccy, dp] = g.what, to = g.pp ? +g.latest + v : +g.latest * (1 + f);
      mv.innerHTML = v ? (g.pp ? `${sg(v, 2)}` : `${sg(v, 0)} %`) : ''; ef.className = 'ef' + (v && Math.abs(one) >= 0.5 ? (one > 0 ? ' up' : ' dn') : '');
      ef.innerHTML = v ? `${krs(one)}<small>${g.id.startsWith('api.') ? '' : `at ${num(to, dp)}${ccy === '%' ? ' %' : ' ' + ccy}`}</small>` : `±${kr(g.std)}<small>per ${g.pp ? '0.25 points' : '10 %'}</small>`;
    });
    const d = [...add.values()].reduce((s, x) => s + x, 0);
    $('bkNow').textContent = kr(base + d);
    $('bkChg').innerHTML = any ? `<span class="${d >= 0 ? 'up' : 'dn'}">${krs(d)}, ${sg(d / base * 100)} %</span> on today’s ${kr(base)}` : 'your share of next year’s profits';
    const tot = with_.reduce((s, h) => s + Math.max(0, h.nok), 0);
    for (const a of $('bkStack').children) { const h = with_.find((x) => x.isin === a.dataset.i), v = Math.max(0, h.nok + (add.get(h.isin) || 0)); a.style.width = (v / tot * 100).toFixed(2) + '%'; }
    const rs = $('bkReset'); if (rs) rs.hidden = !any;
  }

  /* ── since they last reported ── */
  const COLS = [['price', 'Share against the market'], ['eps', 'Next year’s EPS'], ['target', 'Price target'], ['brokers', 'Brokers'], ['nowcast', 'Our nowcast'], ['driver1', 'The price that moves it most'], ['driver2', 'The next one'], ['insiders', 'Insiders'], ['short', 'Sold short']];
  const drv = (e) => { const [sid, label] = String(e.detail || '').split(': '), w = WHAT[sid] || WHAT[sid + '+sh.bwet']; return w ? w[0] : label || sid; };
  function cell(e) {
    if (!e) return '<td class="n">·</td>'; const c = +e.change, k = e.score > 0 ? 'p' : e.score < 0 ? 'm' : ''; let t;
    if (e.line === 'brokers') t = String(e.detail || '').replace(/(\d+) up, (\d+) down/, '$1 ▲ $2 ▼'); else if (e.line === 'insiders') t = (c > 0 ? '+' : c < 0 ? '−' : '') + kshort(c);
    else if (e.line === 'short') t = `${sg(c, 2)} pp`; else if (e.line.startsWith('driver')) t = `${Math.abs(c) < 0.005 ? 'no change' : /rate/i.test(e.detail) && !/spot/i.test(e.detail) ? sg(c, 2) + ' pp' : sg(c) + ' %'}<small>${esc(drv(e))}</small>`;
    else t = `${sg(c)} %`;
    return `<td class="${k}">${t}</td>`;
  }
  function since() {
    const sec = $('sinceSection'), box = $('sinceBox'); if (!sec || !box) return; const H = holdings().filter((h) => B.ev.has(h.isin)); sec.hidden = !H.length; if (!H.length) return;
    const use = COLS.filter(([k]) => H.some((h) => B.ev.get(h.isin).lines[k]));
    H.sort((a, b) => (a.ov.next_report || '9') < (b.ov.next_report || '9') ? -1 : 1);
    box.innerHTML = `<div class="table-wrap"><table class="bk-tab"><thead><tr><th>Since</th>${use.map(([, l]) => `<th>${l}</th>`).join('')}</tr></thead><tbody>${H.map((h) => { const e = B.ev.get(h.isin); return `<tr><td><a href="${href(h.isin)}#rpSince">${esc(h.t)}</a><small>${day(e.since)}</small></td>${use.map(([k]) => cell(e.lines[k])).join('')}</tr>`; }).join('')}</tbody></table></div>`;
    const as = H.map((h) => B.ev.get(h.isin).asof).sort().pop(), miss = holdings().filter((h) => !B.ev.has(h.isin)); $('sinceAsof').textContent = `after the session of ${day(as)}`;
    $('sinceNote').innerHTML = `Green would normally lift the share, red weigh on it; grey is too small to count. A price it pays rather than earns is coloured by what it does to the profit. Facts, not a score: whether they say anything about the next report is graded in March.${miss.length ? ` No line yet for ${list(miss.map((h) => esc(h.t)))}.` : ''}`;
  }

  /* ── the long game: what a buyer at today's prices earns a year, if today's earnings last and in a normal year (api.long_view) ── */
  function longGame() {
    const sec = $('longSection'), box = $('longBox'); if (!sec || !box) return; const H = holdings().map((h) => ({ ...h, l: B.lg.get(h.isin) })), K = H.filter((h) => h.l && fin(h.l.buyer_normal)); sec.hidden = !K.length; if (!K.length) return;
    const w = K.reduce((s, h) => s + h.value, 0), avg = (k) => K.reduce((s, h) => s + h.value * h.l[k], 0) / w, n = avg('buyer_normal'), t = avg('buyer_now'), miss = H.filter((h) => !K.includes(h)), lo = Math.min(0, ...K.flatMap((h) => [+h.l.buyer_now, +h.l.buyer_normal])), hi = Math.max(12, ...K.flatMap((h) => [+h.l.buyer_now, +h.l.buyer_normal])) * 1.04, X = (v) => ((v - lo) / (hi - lo) * 100).toFixed(1) + '%', d = n - t;
    const ticks = []; for (let v = Math.ceil(lo / 5) * 5; v <= hi; v += 5) ticks.push(v);
    box.innerHTML = tight(`<div><div class="bk-big">${num(n, 1)} %</div><div class="bk-chg">a year, in a normal year</div><p class="bk-note" style="font-size:14px;color:var(--text2)">That is what your shares earn for you at today’s prices once profits settle, ${Math.abs(d) < 0.2 ? 'much as they do now' : `against <b>${num(t, 1)} %</b> if today’s profits lasted`}: banks after rates, losses, staff and capital find their level, commodity companies at the median prices of the last five years, the others at their own usual margins.</p><p class="bk-note">Growth above 2 % a year is left out, so companies priced for growth look dear here.${miss.length ? ` Not counted: ${list(miss.map((h) => esc(h.t)))}.` : ''} Each dossier shows the steps.</p></div>
      <div class="bk-lg"><div class="ax">${ticks.map((v) => `<span style="left:${X(v)}">${v} %</span>`).join('')}</div>${K.sort((a, b) => b.value - a.value).map((h) => { const a = +h.l.buyer_now, b = +h.l.buyer_normal; return `<a href="${href(h.isin)}#secLong" title="${esc(h.name)}: ${num(a, 1)} % if today’s earnings last, ${num(b, 1)} % in a normal year"><b>${esc(h.t)}</b><i>${ticks.map((v) => `<s style="left:${X(v)}"></s>`).join('')}<u style="left:${X(Math.min(a, b))};width:${((Math.abs(b - a)) / (hi - lo) * 100).toFixed(1)}%"></u><em class="o" style="left:${X(a)}"></em><em style="left:${X(b)}"></em></i><span>${num(b, 1)} %</span></a>`; }).join('')}<div class="bk-key" style="margin-top:12px"><span><i style="width:9px;height:9px;border-radius:50%;border:2px solid #8fb7cf"></i>if today’s earnings last</span><span><i style="width:11px;height:11px;border-radius:50%;background:#4fc3f7"></i>in a normal year</span></div></div>`);
  }

  /* ── a card's facts, the notes and the sectors ── */
  const FIN = /^Banks|^Insurance|Financial Conglomerates|Credit Services|Capital Markets|Asset Management/;
  function assumes(o) {
    const G = window.DossierAssume; if (!G) return null;
    if (FIN.test(o.industry || '')) return fin(o.pb) && +o.pb > 0 ? `a return on equity of <b>${num(G.roeIn(+o.pb, 0.091) * 100, 1)} %</b> for ever${fin(o.roe) ? `; the last year gave ${num(o.roe, 1)} %` : ''}` : null;
    if (!fin(o.pe_fwd) || !(+o.pe_fwd > 0)) return null; const r = G.growthIn(window.INTEL.peFwd(o), 0.09), g = r.g * 100;
    return `profits that ${Math.abs(g) < 0.5 ? '<b>stand still</b>' : `${g > 0 ? 'grow' : 'shrink'} <b>${r.cap ? 'more than ' : ''}${num(Math.abs(g), 0)} % a year</b>`} for ten years`;
  }
  const LINE = { eps: 'next year’s EPS', target: 'target', price: 'share against the market', nowcast: 'our nowcast' };
  function card(isin) {
    if (!B.ready) return ''; const h = holdings().find((x) => x.isin === isin); if (!h) return ''; const o = h.ov, rd = B.radar.get(isin), e = B.ev.get(isin), out = [];
    if (o.next_report && until(o.next_report) >= 0) { const d = until(o.next_report); out.push(['Reports', `<b>${day(o.next_report, { weekday: 'short', day: 'numeric', month: 'short' })}</b>, ${d === 0 ? 'today' : d === 1 ? 'tomorrow' : `in ${d} days`}${fin(o.next_move) ? `: ±${kr(o.next_move * h.value)}, ±${num(o.next_move * 100, 1)} %` : ''}${rd && +rd.risk_points ? ` <span class="rk">${rd.risk_points} of 3 warning signs</span>` : ''}`]); }
    const f = B.fc.get(isin), fl = f && window.Outlook ? Outlook.line(f) : null; if (fl) out.push(['We expect', fl]);
    const nr = (B.rd.get(isin) || {}).normal; if (nr && fin(nr.pay)) out.push(['Normal year', `pays a buyer <b>${num(nr.pay, 1)} %</b> a year; ordinary is ${num(nr.ordinary, 0)} %`]); else if (nr && nr.code === 'owns') out.push(['What it owns', `<b>NOK ${num(nr.v, nr.v >= 99.5 ? 0 : 2)}</b> a share; it costs ${num(Math.abs(nr.gap), 0)} % ${nr.gap >= 0 ? 'less' : 'more'}`]);
    const a = nr && nr.code === 'owns' ? null : assumes(o); if (a) out.push(['Price assumes', a]);
    if (e) { const L = Object.values(e.lines).filter((x) => x.score && (LINE[x.line] || x.line.startsWith('driver'))).sort((x, y) => Math.abs(y.change) - Math.abs(x.change)).slice(0, 3).map((x) => `${esc(LINE[x.line] || drv(x))} <span class="${x.score > 0 ? 'up' : 'dn'}">${sg(x.change, 1)}${/rate/i.test(x.detail || '') && x.line.startsWith('driver') && !/spot/i.test(x.detail) ? ' pp' : ' %'}</span>`); if (L.length) out.push([`Since ${day(e.since)}`, L.join(' · ')]); }
    const v = +o.insider_net_value_90d; if (Math.abs(v) >= 5e5) out.push(['Insiders', `${v > 0 ? 'bought' : 'sold'} <b>${kr(Math.abs(v))}</b> net in 90 days`]);      // staff programmes left out (ENEXT sql/intel_views.sql)
    return out.length ? `<dl class="bk-f">${out.map(([k, t]) => `<dt>${k}</dt><dd>${tight(t)}</dd>`).join('')}</dl>` : '';
  }
  function notes() {
    if (!B.ready) return null; const H = holdings(), N = [], add = (p, t) => N.push({ p, t });
    for (const h of H) {
      const o = h.ov, d = o.next_report ? until(o.next_report) : 999, rd = B.radar.get(h.isin), e = B.ev.get(h.isin), pl = h.avg > 0 ? (h.price / h.avg - 1) * 100 : null;
      if (d >= 0 && d <= 10) add(100 - d, `${A(h)} reports ${d === 0 ? 'today' : d === 1 ? 'tomorrow' : `in ${d} days`}. An ordinary report day is worth ±${kr(o.next_move * h.value)} to you.`);
      if (rd && +rd.risk_points >= 2) add(92, `${A(h)} goes into its report with <b>${rd.risk_points} of 3 warning signs</b>: ${(rd.risk_flags || []).join(' and ')}. They are on trial until February is graded.`);
      const hist = (priceHistory[h.isin] || []).map((r) => +r.modal_price).filter((x) => x > 0).slice(-61), r = hist.slice(1).map((x, i) => x / hist[i] - 1), sd = r.length > 20 ? Math.sqrt(r.reduce((s, x) => s + x * x, 0) / r.length) * 100 : null, mv = holdingDayPct(h.isin);
      if (sd && fin(mv) && Math.abs(mv) > 2.2 * sd) add(85 + Math.abs(mv) / sd, `${A(h)} moved <b>${sg(mv)} %</b> in the last session, ${num(Math.abs(mv) / sd, 1)} times its usual day.`);
      const x = e && e.lines.eps; if (x && Math.abs(x.change) >= 6) add(55 + Math.min(20, Math.abs(x.change)), `Analysts have ${x.change < 0 ? 'cut' : 'raised'} ${A(h, h.name + '’s')} EPS for next year by <b>${num(Math.abs(x.change), 0)} %</b> since it reported on ${day(e.since)}.`);
      const s = e && e.lines.short; if (s && +s.change >= 0.4) add(52 + +s.change, `Disclosed short positions in ${A(h)} have grown by <b>${num(s.change, 2)} points</b> to ${num(s.now_value, 2)} % of the company since ${day(e.since)}.`);
      if (h.w > 0.2) add(60 + h.w * 50, `${A(h)} is <b>${num(h.w * 100)} %</b> of the portfolio.`);
      if (fin(pl) && Math.abs(pl) >= 25) add(30 + Math.abs(pl) / 10, `${A(h)} is <b>${sg(pl, 0)} %</b> since you bought${h.w > 1.3 / H.length ? `, and has grown to ${num(h.w * 100)} % of the portfolio` : ''}.`);
      const v = +o.insider_net_value_90d; if (Math.abs(v) >= 1e6) add(48, `Insiders in ${A(h)} have ${v > 0 ? 'bought' : 'sold'} for <b>${kr(Math.abs(v))}</b> net in 90 days.`);
    }
    const fs = H.filter((h) => B.fc.has(h.isin) && fin(B.fc.get(h.isin).p_beat) && h.ov.next_report && until(h.ov.next_report) <= 60).map((h) => ({ h, p: +B.fc.get(h.isin).p_beat })).sort((a, b) => b.p - a.p);
    if (fs.length > 2 && fs[0].p >= 0.58 && fs[fs.length - 1].p <= 0.44) add(66, `Of your companies reporting next, ${A(fs[0].h)} has the best chance of beating the analysts (<b>${Math.round(fs[0].p * 100)} %</b>) and ${A(fs[fs.length - 1].h)} the worst (<b>${Math.round(fs[fs.length - 1].p * 100)} %</b>).`);
    const S = {}; for (const h of H) { const k = sector(h.isin); S[k] = (S[k] || 0) + h.w; } const t = Object.entries(S).sort((a, b) => b[1] - a[1])[0];
    if (t && t[1] > 0.35 && H.length > 2) add(58 + t[1] * 20, `<b>${esc(t[0])}</b> is ${num(t[1] * 100)} % of the portfolio.`);
    const dv = typeof divStats !== 'undefined' && divStats && divStats.next; if (dv) { const p = dv.pay_date || dv.ex_date, d = until(p); if (d >= 0 && d <= 45) add(50 - d / 10, `Next dividend: <b>${kr(dv.total)}</b> from ${esc(ticker(dv.isin))} on ${day(p, { day: 'numeric', month: 'long' })}.`); }
    const seen = {}; return N.sort((a, b) => b.p - a.p).filter((n) => { const k = (n.t.match(/isin=([A-Z0-9]+)/) || [])[1]; if (!k) return true; seen[k] = (seen[k] || 0) + 1; return seen[k] <= 2; }).slice(0, 7).map((n) => ({ p: n.p, t: tight(n.t) }));
  }
  const SEC = { 'Financial Services': 'Banks and finance', 'Basic Materials': 'Materials', 'Consumer Defensive': 'Food', 'Consumer Cyclical': 'Consumer', 'Communication Services': 'Telecom and media', Industrials: 'Industry', Healthcare: 'Health', Utilities: 'Power' };
  function sector(isin) { const o = B.ov.get(isin) || {}, i = o.industry || ''; return /^Insurance/.test(i) ? 'Insurance' : i === 'Marine Shipping' || i === 'Oil & Gas Midstream' ? 'Shipping' : i === 'Farm Products' ? 'Seafood' : SEC[o.sector] || o.sector || 'Other'; }

  /* ── loading and drawing ── */
  function draw() {
    if (typeof renderHoldingsView === 'function') renderHoldingsView();
    for (const [k, id, f] of [['ahead', 'aheadSection', ahead], ['rides', 'ridesSection', rides], ['since', 'sinceSection', since], ['long', 'longSection', longGame]]) { const el = $(id); if (el) { el.hidden = false; lazyRender(k, id, f); } }
    if (typeof renderTreemap === 'function') lazyRender('treemap', 'treemap', renderTreemap);
  }
  async function load() {
    const isins = [...positions.keys()], key = isins.slice().sort().join(','); if (!isins.length) { for (const id of ['aheadSection', 'ridesSection', 'longSection', 'sinceSection']) if ($(id)) $(id).hidden = true; B.key = null; return; }
    if (key !== B.key) {
      B.key = key; const q = `isin=in.(${key})`;
      const [rd, ov, mod, past, ev, radar, fc, lg] = await Promise.all([window.Reading ? Reading.all().catch(() => new Map()) : new Map(), I.overview(), I.once(`model_latest?variant=eq.guided&${q}&select=isin,ticker,asof_date,meta,drivers,below,years`),
        I.once(`report_reactions?${q}&x_1d=not.is.null&select=isin,period,fiscal_year,report_session,x_1d&order=report_session.desc`),
        I.once(`report_evidence?${q}&select=isin,asof_date,since_session,line,now_value,change,score,detail&order=asof_date.desc&limit=${isins.length * 9}`), I.once(`report_radar?${q}&select=isin,risk_points,risk_flags`),
        I.once(`report_forecast_latest?${q}`), I.once(`long_view_latest?${q}&select=isin,method,buyer_now,buyer_normal,now,normal,unit`)]);
      if (key !== B.key) return;                                 // a trade changed the holdings meanwhile: the newer load draws
      B.rd = rd; B.ov = new Map((ov || []).map((r) => [r.isin, r])); B.mod = new Map((mod || []).map((m) => [m.isin, m])); B.radar = new Map((radar || []).map((r) => [r.isin, r])); B.fc = new Map((fc || []).map((r) => [r.isin, r])); B.lg = new Map((lg || []).map((r) => [r.isin, r]));
      B.past = new Map(); for (const r of past || []) B.past.set(r.isin, [...(B.past.get(r.isin) || []), r]);
      B.ev = new Map(); for (const r of ev || []) { const o = B.ev.get(r.isin) || { asof: r.asof_date, since: r.since_session, lines: {} }; if (o.asof === r.asof_date) o.lines[r.line] = r; B.ev.set(r.isin, o); }
      B.ready = true;
    }
    draw();
  }
  let w = innerWidth, t = null; addEventListener('resize', () => { if (Math.abs(innerWidth - w) < 8 || !B.ready) return; w = innerWidth; clearTimeout(t); t = setTimeout(() => { ahead(); }, 160); });
  window.Book = { load, card, notes, sector, state: B, profits, aheadRows };
})();
