/* dossier-peers.js — the dossier's peers panel (T-83, 2026-12-22). The company against its industry, from api.stock_overview
   (ENEXT sql/stock_overview.sql, every listed stock in NOK): valuation, quality, expectations, momentum and positioning, each
   as the company's value, the peer median, the gap and where it sits among them (a strip with every peer on it), then the
   peers themselves with links to their dossiers.

   Peers: the same Yahoo industry among names that trade (20-day turnover ≥ 0.2 MNOK a day). Under five, the related
   industries in RELATED join (Yahoo files Frontline as midstream, its tanker peers as marine shipping; Equinor is alone as
   integrated), then the sector. Multiples count only when positive (a loss has no P/E); net debt / EBITDA keeps net cash.
   DossierPeers.render(isin) resolves to the peers, or null when the company has no profile (the panel stays hidden). */
(function () {
  'use strict';
  const { safeGet } = window.INTEL;
  const $ = (id) => document.getElementById(id);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sgn = (v, dp = 1) => !fin(v) ? '—' : (+v > 0 ? '+' : +v < 0 ? '−' : '±') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const median = (xs) => { const a = xs.slice().sort((x, y) => x - y), n = a.length; return !n ? null : n % 2 ? a[(n - 1) / 2] : (a[n / 2 - 1] + a[n / 2]) / 2; };
  const quant = (xs, q) => { const a = xs.slice().sort((x, y) => x - y); if (!a.length) return null; const i = (a.length - 1) * q, lo = Math.floor(i); return a[lo] + (a[Math.min(lo + 1, a.length - 1)] - a[lo]) * (i - lo); };
  const MIN_TURNOVER = 0.2, MIN_PEERS = 5, MIN_VALUES = 4;
  // a size floor too: shells and micro-caps drag the medians (Hydro's sector fallback once set it against four names
  // worth under 0.3 bn NOK); at least 1 bn NOK, or a third of a small company's own value
  const sizeFloor = (me) => Math.min(1000, (+me.mcap_mnok || 0) / 3);
  const RELATED = { 'Oil & Gas Midstream': ['Marine Shipping'], 'Oil & Gas Integrated': ['Oil & Gas E&P'], 'Banks - Diversified': ['Banks - Regional'] };

  // [column, label, kind, group]; kind: 'x' a multiple (gap in %, positive only), 'nd' a multiple that may be negative,
  // 'pct' a percentage (gap in points), 'pos' the place in the 52-week range (0–100)
  const ROWS = [
    ['pe_fwd', "P/E, next year's earnings", 'x', 'Valuation'], ['pe_ttm', 'P/E, last twelve months', 'x', 'Valuation'],
    ['pb', 'Price / book', 'x', 'Valuation'], ['ev_ebit', 'EV / EBIT', 'x', 'Valuation'],
    ['div_yield', 'Dividend yield, %', 'pct', 'Valuation'], ['fcf_yield', 'Free-cash-flow yield, %', 'pct', 'Valuation'],
    ['roe', 'Return on equity, %', 'pct', 'Quality'], ['ebit_margin', 'EBIT margin, %', 'pct', 'Quality'],
    ['nd_ebitda', 'Net debt / EBITDA', 'nd', 'Quality'],
    ['eps_rev_30d', 'EPS estimate, change in 30 days, %', 'pct', 'Expectations'], ['eps_rev_90d', 'EPS estimate, change in 90 days, %', 'pct', 'Expectations'],
    ['eps_growth_fwd', 'EPS growth next year, %', 'pct', 'Expectations'], ['target_upside', "Analysts' target vs the price, %", 'pct', 'Expectations'],
    ['r1m', 'Share price, 1 month, %', 'pct', 'Momentum'], ['r3m', 'Share price, 3 months, %', 'pct', 'Momentum'],
    ['rytd', 'Share price, this year, %', 'pct', 'Momentum'], ['r1y', 'Share price, 1 year, %', 'pct', 'Momentum'],
    ['pos_52w', 'Place in the 52-week range, %', 'pos', 'Momentum'],
    ['short_pct', 'Short interest, % of shares', 'pct', 'Positioning'],
  ];
  const ok = (kind, v) => fin(v) && (kind !== 'x' || +v > 0);
  // a bank's cash flow swings with deposits and lending, and it has no EBIT or net debt in the industrial sense
  const BANK_SKIP = new Set(['fcf_yield', 'ev_ebit', 'ebit_margin', 'nd_ebitda']);
  const isBank = (me) => /bank/i.test(me.industry || '') || /insurance|capital markets|credit services/i.test(me.industry || '');

  function pickPeers(me, all) {
    const floor = sizeFloor(me);
    const traded = all.filter((s) => s.isin !== me.isin && +s.turnover_20d_mnok >= MIN_TURNOVER && +s.mcap_mnok >= floor);
    let peers = me.industry ? traded.filter((s) => s.industry === me.industry) : [], basis = me.industry || me.sector || '';
    if (peers.length < MIN_PEERS && RELATED[me.industry]) {
      const rel = RELATED[me.industry];
      peers = traded.filter((s) => s.industry === me.industry || rel.includes(s.industry));
      basis = [me.industry].concat(rel).join(' and ');
    }
    if (peers.length < MIN_PEERS && me.sector) { peers = traded.filter((s) => s.sector === me.sector); basis = `${me.sector} (sector)`; }
    return { peers, basis, floor };
  }

  function metric(me, peers, [col, label, kind, group]) {
    const pv = peers.map((p) => ({ p, v: +p[col] })).filter((x) => ok(kind, x.v));
    const v = ok(kind, me[col]) ? +me[col] : null;
    if (v == null || pv.length < MIN_VALUES) return null;
    const vals = pv.map((x) => x.v), med = median(vals);
    const gap = kind === 'x' || kind === 'nd' ? (kind === 'x' && med > 0 ? (v / med - 1) * 100 : v - med) : v - med;
    const above = vals.filter((x) => x < v).length / vals.length;
    return { col, label, kind, group, v, med, gap, above, pv, n: vals.length };
  }
  const fmtV = (m, v) => m.kind === 'x' || m.kind === 'nd' ? `${num(v, 1)}×` : m.kind === 'pos' ? `${num(v, 0)}%` : `${num(v, 1)}%`;
  const fmtGap = (m) => m.kind === 'x' ? `${num(Math.abs(m.gap), 0)}% ${m.gap < 0 ? 'below' : 'above'}` : m.kind === 'nd' ? `${sgn(m.gap, 1)}×` : `${sgn(m.gap, 1)} pts`;

  function strip(m, me) {
    const all = m.pv.map((x) => x.v).concat([m.v]);
    let lo = Math.min(quant(all, 0.05), m.v), hi = Math.max(quant(all, 0.95), m.v);
    if (hi - lo < 1e-9) { lo -= 1; hi += 1; }
    const pad = (hi - lo) * 0.04, X = (v) => Math.max(0, Math.min(100, ((v - lo + pad) / (hi - lo + 2 * pad)) * 100));
    const dots = m.pv.map((x) => {
      const out = x.v < lo || x.v > hi;
      return `<i class="pr-dot${out ? ' out' : ''}" style="left:${X(x.v).toFixed(2)}%" title="${esc(x.p.ticker)}: ${esc(fmtV(m, x.v))}"></i>`;
    }).join('');
    return `<span class="pr-trk">${dots}<b class="pr-med" style="left:${X(m.med).toFixed(2)}%" title="peer median ${esc(fmtV(m, m.med))}"></b>` +
      `<b class="pr-me" style="left:${X(m.v).toFixed(2)}%" title="${esc(me.ticker)}: ${esc(fmtV(m, m.v))}"></b></span>`;
  }

  function lede(me, ms, basis, n) {
    const g = (c) => ms.find((m) => m.col === c), out = [];
    const pe = g('pe_fwd') || g('pe_ttm');
    const where = String(basis).replace(/ \(sector\)$/, '');
    if (pe) out.push(`${esc(me.ticker)} trades at <b>${num(pe.v, 1)}×</b> ${pe.col === 'pe_fwd' ? "next year's earnings" : 'its last twelve months'} against <b>${num(pe.med, 1)}×</b> for its ${n} peers in ${esc(where)}, ${fmtGap(pe)} the median`);
    const roe = g('roe');
    if (roe) out.push(`its return on equity is ${num(roe.v, 1)}% against ${num(roe.med, 1)}%`);
    const r1 = g('r1y');
    const s1 = r1 ? `Over the year the share ${r1.v >= 0 ? 'rose' : 'fell'} ${num(Math.abs(r1.v), 0)}%, the median peer ${r1.med >= 0 ? 'rose' : 'fell'} ${num(Math.abs(r1.med), 0)}%` : '';
    const p52 = g('pos_52w');
    const s2 = p52 ? `it sits ${num(p52.v, 0)}% of the way up its 52-week range (${num(me.lo_52w, 2)}–${num(me.hi_52w, 2)} NOK)` : '';
    const a = out.length ? out.join(', and ') + '.' : '';
    const b = [s1, s2].filter(Boolean).join('; ');
    return a + (b ? ' ' + b.charAt(0).toUpperCase() + b.slice(1) + '.' : '');
  }

  function peerTable(me, peers, showAll) {
    const rows = peers.concat([me]).sort((a, b) => (+b.mcap_mnok || 0) - (+a.mcap_mnok || 0));
    const lim = showAll ? rows.length : Math.min(rows.length, 15);
    let shown = rows.slice(0, lim);
    if (!shown.includes(me)) shown = shown.slice(0, lim - 1).concat([me]);
    const td = (v, f) => `<td class="num">${f(v)}</td>`;
    const x = (v) => fin(v) && +v > 0 ? `${num(v, 1)}×` : '—', p = (v) => fin(v) ? `${num(v, 1)}%` : '—';
    const r = (v) => fin(v) ? `<span class="${+v > 0 ? 'rp-u' : +v < 0 ? 'rp-d' : ''}">${sgn(v, 0)}%</span>` : '—';
    const d = (s) => s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }) : '—';
    return `<div class="md-tbl-wrap"><table class="rp-tbl pr-tbl"><thead><tr><th>Ticker</th><th>Name</th><th class="num">Mcap, bn</th><th class="num">P/E next yr</th><th class="num">P/B</th><th class="num">ROE</th><th class="num">Yield</th><th class="num">1 year</th><th class="num">52-wk</th><th class="num">Report</th></tr></thead><tbody>${
      shown.map((s) => `<tr class="${s === me ? 'me' : ''}"><td class="nm">${s === me ? esc(s.ticker) : `<a href="dossier.html?isin=${encodeURIComponent(s.isin)}">${esc(s.ticker)}</a>`}</td>` +
        `<td class="tt"><span>${esc(s.name)}</span></td>${td(s.mcap_mnok, (v) => fin(v) ? num(v / 1000, 1) : '—')}${td(s.pe_fwd, x)}${td(s.pb, x)}${td(s.roe, p)}${td(s.div_yield, p)}${td(s.r1y, r)}` +
        `${td(s.pos_52w, (v) => fin(v) ? `${num(v, 0)}%` : '—')}${td(s.next_report, d)}</tr>`).join('')}</tbody></table></div>` +
      (rows.length > lim ? `<button class="pr-more" data-all="1">All ${rows.length} names</button>` : '');
  }

  async function render(isin) {
    const cols = 'isin,ticker,name,sector,industry,mcap_mnok,mcap_est,turnover_20d_mnok,price_nok,hi_52w,lo_52w,pos_52w,next_report,' +
      ROWS.map((r) => r[0]).filter((c) => c !== 'pos_52w').join(',');
    const all = await safeGet(`stock_overview?select=${cols}`);
    const me = (all || []).find((s) => s.isin === isin);
    if (!me || (!me.industry && !me.sector)) return null;
    const { peers, basis, floor } = pickPeers(me, all);
    if (peers.length < 3) return null;
    const ms = ROWS.filter((r) => !(isBank(me) && BANK_SKIP.has(r[0]))).map((r) => metric(me, peers, r)).filter(Boolean);
    if (!ms.length) return null;
    $('secPeers').style.display = '';
    $('prMeta').textContent = `${basis} · ${peers.length} peers worth ≥ ${num(floor / 1000, floor < 1000 ? 2 : 0)} bn NOK, trading ≥ ${MIN_TURNOVER} MNOK a day · api.stock_overview`;
    const jump = $('jump'), after = jump && jump.querySelector('a[href="#secChart"]');
    if (jump && !jump.querySelector('a[href="#secPeers"]')) (after ? after.insertAdjacentHTML('afterend', '<a href="#secPeers">Peers</a>') : jump.insertAdjacentHTML('beforeend', '<a href="#secPeers">Peers</a>'));
    let g0 = '', rows = '';
    for (const m of ms) {
      if (m.group !== g0) { rows += `<div class="pr-g">${esc(m.group)}</div>`; g0 = m.group; }
      rows += `<div class="pr-row"><span class="l">${esc(m.label)}</span><span class="v">${fmtV(m, m.v)}</span><span class="md">${fmtV(m, m.med)}</span>` +
        `<span class="gp">${fmtGap(m)}</span>${strip(m, me)}<span class="pc">above ${num(100 * m.above, 0)}% of ${m.n}</span></div>`;
    }
    const paint = (showAll) => {
      $('prBody').innerHTML = `<div class="md-lede pr-lede">${lede(me, ms, basis, peers.length)}</div>
        <div class="pr-head"><span></span><span class="v">${esc(me.ticker)}</span><span class="md">Peer median</span><span class="gp">Gap</span><span class="sk">Every peer · <b class="pr-me-k"></b>${esc(me.ticker)} · <b class="pr-med-k"></b>median</span><span class="pc"></span></div>
        ${rows}
        <div class="rp-sub-h">The peers</div>${peerTable(me, peers, showAll)}
        <div class="rp-note">In NOK, from each company's last four reported quarters (Yahoo statements) and Yahoo's consensus for next year; prices from DN's close. Peers worth under ${num(floor / 1000, floor < 1000 ? 2 : 0)} bn NOK or trading under ${MIN_TURNOVER} MNOK a day are left out; a multiple counts only when it is positive, and a line needs ${MIN_VALUES} peers with a value. ${me.mcap_est ? 'The market cap here is estimated (shares from the statements × the price). ' : ''}Hover a dot for the peer.</div>`;
      const b = $('prBody').querySelector('.pr-more'); if (b) b.addEventListener('click', () => paint(true));
    };
    paint(false);
    return peers;
  }
  window.DossierPeers = { render };
})();
