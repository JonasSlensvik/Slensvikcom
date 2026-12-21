/* Stocks — every Oslo-listed share on one page (2026-12-21). One request: api.stock_overview (ENEXT sql/stock_overview.sql),
   one row per stock with size, momentum, valuation (NOK, TTM and forward), quality, revisions, the next report, positioning
   and how much of our OSINT reaches it. Map (squarified treemap, sector → stock, area = market cap), sector medians,
   screens, and the full table with column views. Every row and tile opens the dossier. */
(() => {
  'use strict';
  const API = 'https://api.slensvik.com';
  const $ = (s, r = document) => r.querySelector(s);
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, d = 1) => (fin(v) ? (+v).toLocaleString('en-GB', { minimumFractionDigits: d, maximumFractionDigits: d }) : '—');
  const pct = (v, d = 1) => (fin(v) ? `${+v > 0 ? '+' : +v < 0 ? '−' : ''}${Math.abs(+v).toFixed(d)}%` : '—');
  const mnok = (v) => (!fin(v) ? '—' : +v >= 1e5 ? `${(+v / 1e3).toFixed(0)} bn` : +v >= 1e3 ? `${(+v / 1e3).toFixed(1)} bn` : `${(+v).toFixed(0)} m`);
  const kr = (v) => (!fin(v) ? '—' : Math.abs(+v) >= 1e6 ? `${(+v / 1e6).toFixed(1)}m` : Math.abs(+v) >= 1e3 ? `${(+v / 1e3).toFixed(0)}k` : (+v).toFixed(0));
  const median = (a) => { const v = a.filter(fin).map(Number).sort((x, y) => x - y); if (!v.length) return null; const m = v.length >> 1; return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2; };
  const dossier = (r) => `dossier.html?isin=${encodeURIComponent(r.isin)}`;
  const signCls = (v) => (!fin(v) ? 'faint' : +v > 0 ? 'up' : +v < 0 ? 'down' : '');

  let ROWS = [];

  // ── metrics: label, how to show, and (for the map) the symmetric range of the colour scale ─────────────────────────
  const METRICS = {
    r1d: { label: '1D', fmt: (v) => pct(v), range: 3, div: true },
    r1m: { label: '1M', fmt: (v) => pct(v), range: 10, div: true },
    rytd: { label: 'YTD', fmt: (v) => pct(v), range: 30, div: true },
    r1y: { label: '1Y', fmt: (v) => pct(v), range: 50, div: true },
    eps_rev_90d: { label: 'EPS revisions 90d', fmt: (v) => pct(v), range: 15, div: true },
    target_upside: { label: 'Target upside', fmt: (v) => pct(v), range: 30, div: true },
  };

  // ── colour: a diverging ramp, ice (up) ↔ red (down) through a grey midpoint; values beyond ±range saturate ─────────
  function fillFor(v, range) {
    if (!fin(v)) return 'var(--miss)';
    const t = Math.max(-1, Math.min(1, +v / range));
    const p = Math.round(Math.pow(Math.abs(t), 0.75) * 100);
    return `color-mix(in oklab, ${t >= 0 ? 'var(--up)' : 'var(--down)'} ${p}%, var(--mid))`;
  }

  // ── squarified treemap (Bruls, Huizing & van Wijk) ────────────────────────────────────────────────────────────────
  function squarify(items, x, y, w, h) {
    const out = [], total = items.reduce((s, d) => s + d.v, 0);
    if (!total || w <= 0 || h <= 0) return out;
    const k = (w * h) / total;
    const rest = items.map((d) => ({ d, a: d.v * k }));
    let row = [], rx = x, ry = y, rw = w, rh = h;
    const worst = (r, len) => {
      const s = r.reduce((a, e) => a + e.a, 0), mx = Math.max(...r.map((e) => e.a)), mn = Math.min(...r.map((e) => e.a));
      return Math.max((len * len * mx) / (s * s), (s * s) / (len * len * mn));
    };
    const lay = (r) => {
      const s = r.reduce((a, e) => a + e.a, 0);
      if (rw >= rh) { const cw = s / rh; let cy = ry; for (const e of r) { const hh = e.a / cw; out.push({ ...e.d, x: rx, y: cy, w: cw, h: hh }); cy += hh; } rx += cw; rw -= cw; }
      else { const ch = s / rw; let cx = rx; for (const e of r) { const ww = e.a / ch; out.push({ ...e.d, x: cx, y: ry, w: ww, h: ch }); cx += ww; } ry += ch; rh -= ch; }
    };
    while (rest.length) {
      const len = Math.min(rw, rh);
      if (!row.length || worst([...row, rest[0]], len) <= worst(row, len)) row.push(rest.shift());
      else { lay(row); row = []; }
    }
    if (row.length) lay(row);
    return out;
  }

  // ── the map ───────────────────────────────────────────────────────────────────────────────────────────────────────
  let mapMetric = 'r1d';
  function drawMap() {
    const host = $('#stMap'), W = host.clientWidth, H = Math.max(420, Math.min(720, Math.round(W * 0.52)));
    const m = METRICS[mapMetric];
    const withCap = ROWS.filter((r) => fin(r.mcap_mnok) && +r.mcap_mnok > 0);
    const bySector = {};
    for (const r of withCap) (bySector[r.sector || 'Other'] ||= []).push(r);
    const sectors = Object.entries(bySector).map(([name, rs]) => ({ name, rs, v: rs.reduce((s, r) => s + +r.mcap_mnok, 0) }))
      .sort((a, b) => b.v - a.v);
    const sRects = squarify(sectors, 0, 0, W, H);
    let svg = `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="Oslo-listed stocks by sector, area by market cap, colour by ${esc(m.label)}">`;
    for (const s of sRects) {
      const head = s.h > 40 && s.w > 60 ? 15 : 0;
      const tiles = squarify(s.rs.map((r) => ({ r, v: +r.mcap_mnok })).sort((a, b) => b.v - a.v), s.x + 1, s.y + head + 1, s.w - 2, s.h - head - 2);
      svg += `<g class="sec"><rect x="${s.x}" y="${s.y}" width="${s.w}" height="${s.h}" class="sec-bg"/>`;
      if (head) svg += `<text x="${s.x + 5}" y="${s.y + 11}" class="sec-t">${esc(s.name.toUpperCase())} · ${mnok(s.v)}</text>`;
      for (const t of tiles) {
        const r = t.r, v = r[mapMetric], big = t.w > 46 && t.h > 26, huge = t.w > 80 && t.h > 44;
        const fs = Math.max(8, Math.min(20, Math.sqrt(t.w * t.h) / 6));
        svg += `<a href="${dossier(r)}" class="tile" data-i="${ROWS.indexOf(r)}"><rect x="${t.x}" y="${t.y}" width="${Math.max(0, t.w - 1)}" height="${Math.max(0, t.h - 1)}" style="fill:${fillFor(v, m.range)}"/>`;
        if (big) svg += `<text x="${t.x + t.w / 2}" y="${t.y + t.h / 2 - (huge ? fs * 0.15 : -fs * 0.35)}" class="tk" style="font-size:${fs}px">${esc(r.ticker)}</text>`;
        if (huge) svg += `<text x="${t.x + t.w / 2}" y="${t.y + t.h / 2 + fs * 0.95}" class="tv" style="font-size:${Math.max(8, fs * 0.62)}px">${esc(m.fmt(v))}</text>`;
        svg += `</a>`;
      }
      svg += `</g>`;
    }
    host.innerHTML = svg + `</svg>`;
    // legend: the ramp's ends, the midpoint and missing
    $('#stMapLegend').innerHTML = `<span>${esc(m.fmt(-m.range))} or worse</span><i class="ramp"></i><span>${esc(m.fmt(m.range))} or better</span>` +
      `<span class="miss"><i></i>no data</span><span class="faint">area = market cap · ${withCap.length} stocks with a market cap</span>`;
    const tip = $('#stTip');
    host.onmousemove = (e) => {
      const a = e.target.closest('a.tile'); if (!a) { tip.hidden = true; return; }
      const r = ROWS[+a.dataset.i];
      tip.innerHTML = `<b>${esc(r.ticker)}</b> ${esc(r.name)}<br><span class="faint">${esc(r.sector || '')}${r.industry ? ' · ' + esc(r.industry) : ''}</span>` +
        `<div class="tg"><span>Market cap</span><b>${mnok(r.mcap_mnok)} NOK${r.mcap_est ? ' (est.)' : ''}</b><span>1D / YTD / 1Y</span><b>${pct(r.r1d)} · ${pct(r.rytd)} · ${pct(r.r1y)}</b>` +
        `<span>P/E ttm / fwd</span><b>${num(r.pe_ttm)} · ${num(r.pe_fwd)}</b><span>EPS rev. 90d</span><b>${pct(r.eps_rev_90d)}</b>` +
        `<span>Target upside</span><b>${pct(r.target_upside)}${r.target_n ? ` (${r.target_n})` : ''}</b><span>Next report</span><b>${r.next_report || '—'}</b></div>`;
      const b = host.getBoundingClientRect();
      tip.style.left = Math.min(e.clientX - b.left + 14, b.width - 260) + 'px';
      tip.style.top = (e.clientY - b.top + 14) + 'px';
      tip.hidden = false;
    };
    host.onmouseleave = () => (tip.hidden = true);
  }

  // ── tiles across the top ──────────────────────────────────────────────────────────────────────────────────────────
  function drawTiles() {
    const up = ROWS.filter((r) => +r.r1d > 0).length, down = ROWS.filter((r) => +r.r1d < 0).length;
    const cap = ROWS.reduce((s, r) => s + (fin(r.mcap_mnok) ? +r.mcap_mnok : 0), 0);
    const soon = ROWS.filter((r) => fin(r.days_to_report) && +r.days_to_report <= 14).length;
    const upg = ROWS.filter((r) => +r.eps_rev_90d >= 2).length, dng = ROWS.filter((r) => +r.eps_rev_90d <= -2).length;
    const t = [
      ['Today', `${up} up · ${down} down`, `median ${pct(median(ROWS.map((r) => r.r1d)), 2)}`],
      ['Market cap', `${(cap / 1e6).toFixed(2)} tn NOK`, `${ROWS.length} stocks`],
      ['P/E, median', `${num(median(ROWS.map((r) => r.pe_fwd)))} fwd`, `${num(median(ROWS.map((r) => r.pe_ttm)))} trailing`],
      ['Over a year, median', pct(median(ROWS.map((r) => r.r1y))), `YTD ${pct(median(ROWS.map((r) => r.rytd)))}`],
      ['EPS estimates, 90 days', `${upg} up · ${dng} down`, 'next year, ±2 % or more'],
      ['Reports in 14 days', String(soon), `${ROWS.filter((r) => +r.risk_points >= 2 && +r.days_to_report <= 35).length} with 2+ risk points`],
    ];
    $('#stTiles').innerHTML = t.map(([k, v, d]) => `<div class="tile"><div class="k">${k}</div><div class="v">${v}</div><div class="d">${d}</div></div>`).join('');
  }

  // ── sectors ───────────────────────────────────────────────────────────────────────────────────────────────────────
  let secSort = { k: 'cap', dir: -1 };
  function drawSectors() {
    const by = {};
    for (const r of ROWS) (by[r.sector || 'Other'] ||= []).push(r);
    const rows = Object.entries(by).map(([name, rs]) => ({
      name, n: rs.length, cap: rs.reduce((s, r) => s + (fin(r.mcap_mnok) ? +r.mcap_mnok : 0), 0),
      r1d: median(rs.map((r) => r.r1d)), rytd: median(rs.map((r) => r.rytd)), r1y: median(rs.map((r) => r.r1y)),
      pe_fwd: median(rs.map((r) => r.pe_fwd)), pb: median(rs.map((r) => r.pb)), div: median(rs.map((r) => r.div_yield)),
      rev: median(rs.map((r) => r.eps_rev_90d)), up: median(rs.map((r) => r.target_upside)),
    }));
    rows.sort((a, b) => secSort.dir * (((a[secSort.k] ?? -1e9) > (b[secSort.k] ?? -1e9)) ? 1 : -1));
    const cols = [['name', 'Sector'], ['n', 'Stocks'], ['cap', 'Market cap'], ['r1d', '1D'], ['rytd', 'YTD'], ['r1y', '1Y'],
      ['pe_fwd', 'P/E fwd'], ['pb', 'P/B'], ['div', 'Yield'], ['rev', 'EPS rev. 90d'], ['up', 'Target upside']];
    $('#stSectors').innerHTML = `<table class="t"><thead><tr>${cols.map(([k, l]) => `<th data-k="${k}" class="${secSort.k === k ? 'on' : ''}">${l}</th>`).join('')}</tr></thead><tbody>` +
      rows.map((s) => `<tr><td>${esc(s.name)}</td><td>${s.n}</td><td>${mnok(s.cap)}</td><td class="${signCls(s.r1d)}">${pct(s.r1d, 2)}</td>` +
        `<td class="${signCls(s.rytd)}">${pct(s.rytd)}</td><td class="${signCls(s.r1y)}">${pct(s.r1y)}</td><td>${num(s.pe_fwd)}</td><td>${num(s.pb, 2)}</td>` +
        `<td>${fin(s.div) ? num(s.div) + '%' : '—'}</td><td class="${signCls(s.rev)}">${pct(s.rev)}</td><td class="${signCls(s.up)}">${pct(s.up)}</td></tr>`).join('') + `</tbody></table>`;
    $('#stSectors thead').onclick = (e) => { const k = e.target.dataset.k; if (!k) return; secSort = { k, dir: secSort.k === k ? -secSort.dir : -1 }; drawSectors(); };
  }

  // ── screens: short lists of what stands out ───────────────────────────────────────────────────────────────────────
  function drawScreens() {
    const large = (r) => +r.mcap_mnok >= 5000;
    const pick = (f, key, dir, n = 8) => ROWS.filter((r) => f(r) && fin(r[key])).sort((a, b) => dir * (+a[key] - +b[key])).slice(0, n);
    const S = [
      ['Estimates going up', 'next year EPS, change over 90 days · 3+ analysts', pick((r) => +r.eps_n >= 3, 'eps_rev_90d', -1), 'eps_rev_90d', (v) => pct(v)],
      ['Estimates going down', 'next year EPS, change over 90 days · 3+ analysts', pick((r) => +r.eps_n >= 3, 'eps_rev_90d', 1), 'eps_rev_90d', (v) => pct(v)],
      ['Cheap on next year', 'forward P/E, market cap ≥ 5 bn, positive EPS', pick((r) => large(r) && +r.pe_fwd > 0, 'pe_fwd', 1), 'pe_fwd', (v) => num(v)],
      ['Dividend yield', 'trailing 12 months, market cap ≥ 5 bn', pick((r) => large(r) && +r.div_yield > 0, 'div_yield', -1), 'div_yield', (v) => num(v) + '%'],
      ['Most shorted', 'share of the free float, latest Finanstilsynet register', pick(() => true, 'short_pct', -1), 'short_pct', (v) => num(v, 2) + '%'],
      ['Insiders buying', 'net value of insider trades, last 90 days (NOK)', pick((r) => +r.insider_net_value_90d > 0, 'insider_net_value_90d', -1), 'insider_net_value_90d', (v) => kr(v)],
      ['Risky reports ahead', 'earnings risk 2–3 points, report within 35 days', pick((r) => +r.risk_points >= 2 && +r.days_to_report <= 35, 'days_to_report', 1), 'next_report', (v) => v || '—'],
      ['Our nowcast vs consensus', 'OSINT-built estimate against the analysts, next report', pick((r) => r.has_nowcast && fin(r.nowcast_surprise), 'nowcast_surprise', -1, 10), 'nowcast_surprise', (v) => pct(v)],
    ];
    $('#stScreens').innerHTML = S.map(([h, sub, rows, key, f]) => `<div class="scr"><h3>${h}</h3><div class="sub">${sub}</div>` +
      (rows.length ? `<ol>${rows.map((r) => `<li><a href="${dossier(r)}"><b>${esc(r.ticker)}</b><span>${esc(r.name)}</span></a><em class="${key === 'next_report' ? '' : signCls(r[key])}">${esc(f(r[key]))}</em></li>`).join('')}</ol>`
        : '<div class="faint">nothing right now</div>') + `</div>`).join('');
  }

  // ── the table ─────────────────────────────────────────────────────────────────────────────────────────────────────
  const C = {
    ticker: ['Ticker', (r) => `<a href="${dossier(r)}"><b>${esc(r.ticker)}</b></a>`, 's'],
    name: ['Company', (r) => `<span class="nm">${esc(r.name)}</span>`, 's'],
    sector: ['Sector', (r) => esc(r.sector || '—'), 's'],
    mcap_mnok: ['Market cap', (r) => `${mnok(r.mcap_mnok)}${r.mcap_est ? '<sup title="estimated: net income ÷ EPS × price (DN has no close for it)">e</sup>' : ''}`],
    price_nok: ['Price', (r) => num(r.price_nok, 2)],
    r1d: ['1D', (r) => pct(r.r1d, 2), 'p'], r5d: ['5D', (r) => pct(r.r5d), 'p'], r1m: ['1M', (r) => pct(r.r1m), 'p'],
    r3m: ['3M', (r) => pct(r.r3m), 'p'], rytd: ['YTD', (r) => pct(r.rytd), 'p'], r1y: ['1Y', (r) => pct(r.r1y), 'p'], r3y: ['3Y', (r) => pct(r.r3y, 0), 'p'],
    pe_ttm: ['P/E ttm', (r) => num(r.pe_ttm)], pe_fwd: ['P/E fwd', (r) => num(r.pe_fwd)], pb: ['P/B', (r) => num(r.pb, 2)],
    ev_ebit: ['EV/EBIT', (r) => num(r.ev_ebit)], fcf_yield: ['FCF yield', (r) => (fin(r.fcf_yield) ? num(r.fcf_yield) + '%' : '—'), 'p'],
    div_yield: ['Div. yield', (r) => (fin(r.div_yield) ? num(r.div_yield) + '%' : '—')],
    roe: ['ROE', (r) => (fin(r.roe) ? num(r.roe) + '%' : '—'), 'p'], ebit_margin: ['EBIT margin', (r) => (fin(r.ebit_margin) ? num(r.ebit_margin) + '%' : '—'), 'p'],
    nd_ebitda: ['ND/EBITDA', (r) => num(r.nd_ebitda, 2)], revenue_ttm_mnok: ['Revenue ttm', (r) => mnok(r.revenue_ttm_mnok)],
    eps_rev_30d: ['EPS rev. 30d', (r) => pct(r.eps_rev_30d), 'p'], eps_rev_90d: ['EPS rev. 90d', (r) => pct(r.eps_rev_90d), 'p'],
    eps_growth_fwd: ['EPS growth fwd', (r) => pct(r.eps_growth_fwd), 'p'], rev_growth_fwd: ['Rev. growth fwd', (r) => pct(r.rev_growth_fwd), 'p'],
    target_upside: ['Target upside', (r) => pct(r.target_upside), 'p'], target_n: ['Analysts', (r) => r.target_n ?? '—'], rec_key: ['Rating', (r) => esc((r.rec_key || '—').replace('_', ' ')), 's'],
    next_report: ['Next report', (r) => esc(r.next_report || '—'), 's'], days_to_report: ['Days', (r) => r.days_to_report ?? '—'],
    risk_points: ['Risk pts', (r) => (r.risk_points == null ? '—' : `<span class="rp rp${r.risk_points}">${r.risk_points}</span>`)],
    exp_move: ['Exp. move', (r) => (fin(r.exp_move) ? '±' + num(r.exp_move) + '%' : '—')], vol60: ['Vol 60d', (r) => (fin(r.vol60) ? num(r.vol60) + '%' : '—')],
    short_pct: ['Short %', (r) => (fin(r.short_pct) ? num(r.short_pct, 2) : '—')], short_pct_chg: ['Short Δ', (r) => pct(r.short_pct_chg, 2), 'p'],
    insider_net_value_90d: ['Insiders 90d', (r) => kr(r.insider_net_value_90d), 'p'], insider_trades_90d: ['Insider trades', (r) => r.insider_trades_90d ?? '—'],
    dark_side_bias: ['Dark bias', (r) => esc((r.dark_side_bias || '—').toLowerCase()), 's'], signal_count_10d: ['Signals 10d', (r) => r.signal_count_10d ?? '—'],
    nowcast_surprise: ['Nowcast vs cons.', (r) => pct(r.nowcast_surprise), 'p'], n_assets: ['Assets', (r) => r.n_assets || '—'], news_7d: ['News 7d', (r) => r.news_7d || '—'],
    turnover_20d_mnok: ['Turnover/day', (r) => (fin(r.turnover_20d_mnok) ? num(r.turnover_20d_mnok) + ' m' : '—')],
  };
  const VIEWS = {
    Overview: ['ticker', 'name', 'sector', 'mcap_mnok', 'r1d', 'rytd', 'r1y', 'pe_fwd', 'div_yield', 'eps_rev_90d', 'target_upside', 'next_report'],
    Valuation: ['ticker', 'name', 'mcap_mnok', 'price_nok', 'pe_ttm', 'pe_fwd', 'pb', 'ev_ebit', 'fcf_yield', 'div_yield'],
    Quality: ['ticker', 'name', 'sector', 'revenue_ttm_mnok', 'roe', 'ebit_margin', 'nd_ebitda', 'turnover_20d_mnok'],
    Momentum: ['ticker', 'name', 'r1d', 'r5d', 'r1m', 'r3m', 'rytd', 'r1y', 'r3y'],
    Expectations: ['ticker', 'name', 'eps_rev_30d', 'eps_rev_90d', 'eps_growth_fwd', 'rev_growth_fwd', 'target_upside', 'target_n', 'rec_key'],
    'Report & risk': ['ticker', 'name', 'next_report', 'days_to_report', 'risk_points', 'exp_move', 'vol60'],
    Positioning: ['ticker', 'name', 'short_pct', 'short_pct_chg', 'insider_net_value_90d', 'insider_trades_90d', 'dark_side_bias', 'signal_count_10d'],
    OSINT: ['ticker', 'name', 'sector', 'nowcast_surprise', 'n_assets', 'news_7d'],
  };
  let view = 'Overview', sort = { k: 'mcap_mnok', dir: -1 }, q = '', sector = '', size = '';
  function drawTable() {
    const cols = VIEWS[view];
    const sizeOk = (r) => !size || (size === 'L' ? +r.mcap_mnok >= 10000 : size === 'M' ? +r.mcap_mnok >= 1000 && +r.mcap_mnok < 10000 : +r.mcap_mnok < 1000 || !fin(r.mcap_mnok));
    const ql = q.toLowerCase();
    let rows = ROWS.filter((r) => (!sector || (r.sector || 'Other') === sector) && sizeOk(r) &&
      (!ql || (r.ticker || '').toLowerCase().includes(ql) || (r.name || '').toLowerCase().includes(ql)));
    const k = sort.k, str = (C[k] || [])[2] === 's';
    rows = rows.sort((a, b) => {
      const x = a[k], y = b[k];
      if (str) return sort.dir * String(x ?? '').localeCompare(String(y ?? ''));
      if (!fin(x) && !fin(y)) return 0; if (!fin(x)) return 1; if (!fin(y)) return -1;
      return sort.dir * (+x - +y);
    });
    $('#stTable').innerHTML = `<table class="t big"><thead><tr>${cols.map((c) => `<th data-k="${c}" class="${sort.k === c ? 'on' : ''} ${(C[c][2] === 's') ? 'l' : ''}">${C[c][0]}${sort.k === c ? (sort.dir > 0 ? ' ▲' : ' ▼') : ''}</th>`).join('')}</tr></thead><tbody>` +
      rows.map((r) => `<tr>${cols.map((c) => `<td class="${C[c][2] === 's' ? 'l' : ''} ${C[c][2] === 'p' ? signCls(r[c]) : ''}">${C[c][1](r)}</td>`).join('')}</tr>`).join('') + `</tbody></table>`;
    $('#stCount').textContent = `${rows.length} of ${ROWS.length}`;
    $('#stTable thead').onclick = (e) => { const th = e.target.closest('th'); if (!th) return; const k2 = th.dataset.k; sort = { k: k2, dir: sort.k === k2 ? -sort.dir : (C[k2][2] === 's' ? 1 : -1) }; drawTable(); };
  }
  function controls() {
    $('#stViews').innerHTML = Object.keys(VIEWS).map((v) => `<button type="button" class="${v === view ? 'on' : ''}" data-v="${esc(v)}">${esc(v)}</button>`).join('');
    $('#stViews').onclick = (e) => { const v = e.target.dataset.v; if (!v) return; view = v; controls(); drawTable(); };
    const secs = [...new Set(ROWS.map((r) => r.sector || 'Other'))].sort();
    $('#stSector').innerHTML = `<option value="">All sectors</option>` + secs.map((s) => `<option ${s === sector ? 'selected' : ''}>${esc(s)}</option>`).join('');
    $('#stSector').onchange = (e) => { sector = e.target.value; drawTable(); };
    $('#stSize').onchange = (e) => { size = e.target.value; drawTable(); };
    $('#stSearch').oninput = (e) => { q = e.target.value; drawTable(); };
    $('#stMetric').innerHTML = Object.entries(METRICS).map(([k, m]) => `<button type="button" class="${k === mapMetric ? 'on' : ''}" data-m="${k}">${esc(m.label)}</button>`).join('');
    $('#stMetric').onclick = (e) => { const k = e.target.dataset.m; if (!k) return; mapMetric = k; controls(); drawMap(); };
  }

  async function load() {
    try {
      const r = await fetch(`${API}/stock_overview?order=mcap_mnok.desc.nullslast`, { cache: 'no-store' });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      ROWS = await r.json();
    } catch (e) {
      $('#stMap').innerHTML = `<div class="empty">The data didn't load (${esc(e.message)}). The API lives on an iMac at home — try again in a minute.</div>`;
      return;
    }
    const last = ROWS.map((r) => r.price_date).filter(Boolean).sort().pop();
    $('#stAsof').textContent = last ? `prices to ${last}` : '';
    $('#stTally').innerHTML = `<b>${ROWS.length}</b> stocks on Oslo Børs and Euronext Growth Oslo<br>${ROWS.filter((r) => r.has_nowcast).length} with an OSINT nowcast · ${ROWS.filter((r) => +r.n_assets > 0).length} with tracked assets`;
    controls(); drawTiles(); drawMap(); drawSectors(); drawScreens(); drawTable();
    let w = innerWidth;
    addEventListener('resize', () => { if (Math.abs(innerWidth - w) > 40) { w = innerWidth; drawMap(); } });
  }
  window.Stocks = { rows: () => ROWS, squarify };
  document.readyState === 'loading' ? addEventListener('DOMContentLoaded', load) : load();
})();
