/* since-report.js — "Since the last report" (T-96, 2026-12-27; from Stereo's delta table): what has moved since the company last
   reported, one line each: the share against the market, the analysts' EPS and target, broker actions, our nowcast, the prices
   that drive the company (its model's drivers), insiders and short sellers. Every line: the level on the report day, now, the
   change, the path between. An arrow says which way a line points for the share (a dearer input points down). Facts only:
   there is no total and no score. A scored version has to be frozen daily and graded before it is shown (T-96, step 2);
   the radar's first positioning score and conviction v3 both looked right and failed out of sample.

   SinceReport.render(el, isin) fills el and resolves to { date, period, lines } or null (no report on record, el emptied).
   Used by dossier.html (above Road to the Report) and radar.html (the report drawer). Requests go through INTEL.once with the
   same paths as dossier-report.js, so the dossier fetches nothing twice. */
(function () {
  'use strict';
  const I = window.INTEL, get = (p) => I.once(p).then((r) => r || []);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 2) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1, u = ' %') => !fin(v) ? '—' : (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp) + u;
  const dayN = (s) => Math.floor(Date.parse(String(s).slice(0, 10) + 'T00:00:00Z') / 864e5), iso = (n) => new Date(n * 864e5).toISOString().slice(0, 10);
  const dl = (s) => new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  const today = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date());
  const dpOf = (v) => Math.abs(v) >= 1000 ? 0 : Math.abs(v) >= 100 ? 1 : 2;

  // share-saving and incentive programmes aren't a view on the share (the same rule as DR_PROGRAMME in radar.html)
  const PROGRAMME = /share (saving|purchase|incentive|matching)|aksjespare|aksjekjøpsprogram|employee|ansatt|long[- ]term incentive|\bLTI\b|bonus share|allocat|tildel|\bRSU|performance share|restricted share/i;
  // the wires repeat a broker action in two languages, often a day apart: count each firm, direction and couple of days once
  const actDir = (a) => /upgrade|oppgrad/i.test(a.action) ? 2 : /downgrade|nedgrad/i.test(a.action) ? -2
    : /raises|lifts|increases|hever|øker/i.test(a.action) ? 1 : /lowers|cuts|reduces|trims|senker|kutter/i.test(a.action) ? -1 : 0;

  // the line from the report day to now, with the report's level as a hairline
  function spark(pts, dir) {
    const p = pts.filter((q) => fin(q[1])).map((q) => [dayN(q[0]), +q[1]]);
    if (p.length < 3) return '<span class="sr-sp"></span>';
    const W = 120, H = 24, x0 = p[0][0], x1 = p[p.length - 1][0] || x0 + 1, ys = p.map((q) => q[1]), lo = Math.min(...ys), hi = Math.max(...ys), k = hi - lo || 1;
    const X = (x) => 2 + (x - x0) / Math.max(1, x1 - x0) * (W - 9), Y = (y) => 3 + (1 - (y - lo) / k) * (H - 6);
    const c = dir > 0 ? 'var(--green)' : dir < 0 ? 'var(--red)' : 'var(--text2)', e = p[p.length - 1];
    return `<svg class="sr-sp" viewBox="0 0 ${W} ${H}" aria-hidden="true"><line x1="0" x2="${W}" y1="${Y(p[0][1]).toFixed(1)}" y2="${Y(p[0][1]).toFixed(1)}" stroke="rgba(255,255,255,.16)"/>` +
      `<polyline points="${p.map((q) => X(q[0]).toFixed(1) + ',' + Y(q[1]).toFixed(1)).join(' ')}" fill="none" stroke="${c}" stroke-width="1.6" stroke-linejoin="round"/><circle cx="${X(e[0]).toFixed(1)}" cy="${Y(e[1]).toFixed(1)}" r="2.6" fill="${c}"/></svg>`;
  }
  const since = (rows, d, f, v) => rows.filter((r) => fin(v(r))).map((r) => [String(f(r)).slice(0, 10), +v(r)]).filter((p) => p[0] >= d);
  // the level at the report: the last one on or before the day, else the first within three weeks after it
  function anchor(rows, d, f, v) {
    const p = rows.filter((r) => fin(v(r))).map((r) => [String(f(r)).slice(0, 10), +v(r)]);
    const before = p.filter((q) => q[0] <= d).slice(-1)[0], after = p.find((q) => q[0] > d);
    return before || (after && dayN(after[0]) - dayN(d) <= 21 ? after : null);
  }
  const chg = (a, b) => a && b ? (b - a) / Math.abs(a) * 100 : null;
  const side = (v, lim) => !fin(v) || Math.abs(v) < lim ? 0 : v > 0 ? 1 : -1;

  async function collect(isin) {
    const Q = encodeURIComponent(isin), s160 = iso(dayN(today) - 160), s400 = iso(dayN(today) - 400);
    const [hist, closes, excess, cons, targets, brokers, nc, ins, shorts, mods] = await Promise.all([
      get(`report_reactions?isin=eq.${Q}&order=report_session.asc`),
      get(`daily_close_adj?isin=eq.${Q}&order=trade_date.asc`),
      get(`price_excess?isin=eq.${Q}&trade_date=gte.2023-11-01&select=trade_date,xret&order=trade_date.asc`),
      get(`consensus_snapshot?isin=eq.${Q}&horizon=eq.%2B1y&select=snapshot_date,period_end,eps_avg,eps_analysts,eps_ccy&order=snapshot_date.asc`),
      get(`analyst_target_snapshot?isin=eq.${Q}&order=snapshot_date.asc`),
      get(`broker_actions?isin=eq.${Q}&order=published_at.desc&limit=40`),
      get(`nowcast_daily?isin=eq.${Q}&variant=eq.guided&select=asof_date,fiscal_year,period,eps_mid,consensus_eps,card_version&order=asof_date.asc&limit=600`),
      get(`insider_trades_clean?isin=eq.${Q}&trade_date=gte.${s160}&side=in.(BUY,SELL)&select=trade_date,person_name,person_role,side,value,currency,raw_excerpt&order=trade_date.asc`),
      get(`short_interest?isin=eq.${Q}&position_date=gte.${s400}&select=position_date,short_pct&order=position_date.asc`),
      get(`model_latest?isin=eq.${Q}`),
    ]);
    const rep = hist.filter((h) => h.report_session && h.report_session <= today).slice(-1)[0];
    if (!rep || dayN(today) - dayN(rep.report_session) > 200) return null;
    const d0 = String(rep.report_session).slice(0, 10), L = [];

    // the share: from the close on the report day, so the reaction itself is left out
    const px = since(closes, d0, (r) => r.trade_date, (r) => r.adj_close != null ? r.adj_close : r.close);
    if (px.length > 1) {
      const a = px[0][1], b = px[px.length - 1][1], x = excess.filter((r) => r.trade_date > d0 && fin(r.xret)).reduce((t, r) => t * (1 + +r.xret), 1) - 1;
      L.push({ k: 'price', lab: 'Share price', sub: `${sg(x * 100)} against the market`, at: num(a, dpOf(a)), now: num(b, dpOf(b)), d: sg(chg(a, b)), dir: side(x * 100, 2), pts: px });
    }
    // analysts: next year's EPS (the same fiscal year throughout) and the mean target
    const fy = cons.length ? cons[cons.length - 1].period_end : null, c1 = cons.filter((c) => c.period_end === fy), ca = anchor(c1, d0, (r) => r.snapshot_date, (r) => r.eps_avg), cn = c1[c1.length - 1];
    if (ca && cn && +cn.eps_analysts >= 1) {
      const v = chg(ca[1], +cn.eps_avg);
      L.push({ k: 'eps', lab: `Analysts, EPS ${String(fy).slice(0, 4)}`, sub: `${cn.eps_analysts} analyst${+cn.eps_analysts > 1 ? 's' : ''}${cn.eps_ccy && cn.eps_ccy !== 'NOK' ? ` · ${esc(cn.eps_ccy)}` : ''}`, at: num(ca[1]), now: num(cn.eps_avg), d: sg(v), dir: side(v, 1), pts: since(c1, ca[0], (r) => r.snapshot_date, (r) => r.eps_avg) });
    }
    const ta = anchor(targets, d0, (r) => r.snapshot_date, (r) => r.target_mean), tn = targets[targets.length - 1];
    if (ta && tn && fin(tn.target_mean)) {
      const v = chg(ta[1], +tn.target_mean);
      L.push({ k: 'target', lab: 'Analysts’ target', sub: 'the mean', at: num(ta[1], dpOf(ta[1])), now: num(tn.target_mean, dpOf(+tn.target_mean)), d: sg(v), dir: side(v, 1), pts: since(targets, ta[0], (r) => r.snapshot_date, (r) => r.target_mean) });
    }
    const acts = [];
    for (const a of brokers.filter((b) => String(b.published_at).slice(0, 10) > d0)) {
      const k = String(a.firm || '').toLowerCase().replace(/[^a-zæøå0-9]/g, ''), s = Math.sign(actDir(a)), n = dayN(a.published_at);
      if (s && !acts.some((b) => b.k === k && b.s === s && Math.abs(b.n - n) <= 2)) acts.push({ k, s, n });
    }
    if (acts.length) {
      const up = acts.filter((a) => a.s > 0).length, dn = acts.length - up;
      L.push({ k: 'brokers', lab: 'Broker actions', sub: 'ratings and targets, from the wires', at: '', now: `${up} up · ${dn} down`, d: '', dir: side(up - dn, 2) });
    }
    // our nowcast of the coming quarter, counted only under the card in use now: a rebuilt card (it takes in a new report)
    // moves the number without the market moving, so an older card's level is no starting point
    const nq = nc.filter((r) => fin(r.eps_mid) && r.asof_date >= d0), ln = nq[nq.length - 1];
    if (ln) {
      const same = nq.filter((r) => r.fiscal_year === ln.fiscal_year && r.period === ln.period), first = nq.filter((r) => qk(r) > qk(rep)).map(qk).sort()[0];
      const quarter = first ? nq.filter((r) => qk(r) === first) : same, card = quarter.length ? quarter[quarter.length - 1].card_version : null;
      const use = quarter.filter((r) => r.card_version === card), a = use[0], b = use[use.length - 1], reset = use.length < quarter.length;
      if (use.length > 2) { const v = chg(+a.eps_mid, +b.eps_mid);
        L.push({ k: 'nowcast', lab: `Our nowcast, ${b.period} EPS`, sub: `${fin(b.consensus_eps) ? `consensus ${num(b.consensus_eps)}` : 'no consensus'}${reset ? ` · counted from ${dl(a.asof_date)}, when its card was updated` : ''}`, at: num(a.eps_mid), now: num(b.eps_mid), d: sg(v), dir: side(v, 1), pts: use.map((r) => [r.asof_date, r.eps_mid]) }); }
    }
    // the prices that drive it: the model's two drivers with the widest swing
    const mod = mods.find((m) => m.variant === 'guided') || mods[0];
    const dr = mod ? Object.values(mod.drivers || {}).filter((x) => x && x.series && x.series[0] && x.sens).sort((a, b) => (+b.swing || 0) - (+a.swing || 0)).slice(0, 2) : [];
    if (dr.length) {
      const ids = [...new Set(dr.map((x) => x.series[0]))], h = await get(`rpc/world_history?ids=${encodeURIComponent('{' + ids.join(',') + '}')}&since=${iso(dayN(d0) - 12)}`);
      for (const x of dr) {
        const r = h.find((q) => q.series_id === x.series[0]); if (!r) continue;
        const rows = r.dates.map((t, i) => ({ t, v: r.vals[i] })), a = anchor(rows, d0, (q) => q.t, (q) => q.v), b = rows.filter((q) => fin(q.v)).slice(-1)[0];
        if (!a || !b) continue;
        const rate = /policy|rate/i.test(x.label || '') || x.unit === '%' || x.unit === 'pct', v = rate ? (+b.v - a[1]) : chg(a[1], +b.v), s = Math.sign(+x.sens);
        L.push({ k: 'driver', lab: esc(String(x.label || x.series[0]).replace(/,? ?[\d.]+[- ](month|day)s?[- ](lag|earlier).*$/i, '').replace(/ \d+ days earlier$/, '')), sub: `${s > 0 ? 'more is better' : 'a cost: less is better'}${x.unit && !rate && !/\//.test(x.label || '') ? ` · ${esc(x.unit)}` : ''}`,
          at: rate ? num(a[1], 2) + ' %' : num(a[1], dpOf(a[1])), now: rate ? num(b.v, 2) + ' %' : num(b.v, dpOf(+b.v)), d: rate ? sg(v, 2, ' pp') : sg(v), dir: s * side(v, rate ? 0.1 : 2), pts: rows.filter((q) => q.t >= a[0] && fin(q.v)).map((q) => [q.t, q.v]) });
      }
    }
    // people: insiders' net trades, short sellers' position
    const it = ins.filter((t) => t.trade_date > d0 && fin(t.value) && !PROGRAMME.test(t.raw_excerpt || ''));
    if (it.length) {
      const net = it.reduce((t, r) => t + (r.side === 'BUY' ? 1 : -1) * +r.value, 0), buys = it.filter((t) => t.side === 'BUY').length;
      L.push({ k: 'insiders', lab: 'Insiders, net', sub: `${buys} bought · ${it.length - buys} sold, programmes left out`, at: '', now: `${sg(net / 1e6, Math.abs(net) < 1e6 ? 2 : 1, '')} m`, d: '', dir: side(net, 5e5) });
    }
    const sa = anchor(shorts, d0, (r) => r.position_date, (r) => r.short_pct), sn = shorts[shorts.length - 1];
    if (sa && sn && (sa[1] > 0 || +sn.short_pct > 0)) {
      const v = +sn.short_pct - sa[1];
      L.push({ k: 'short', lab: 'Sold short', sub: 'positions over 0.5 %, share of the company', at: num(sa[1]) + ' %', now: num(sn.short_pct) + ' %', d: sg(v, 2, ' pp'), dir: -side(v, 0.15), pts: since(shorts, sa[0], (r) => r.position_date, (r) => r.short_pct) });
    }
    return { date: d0, period: `${rep.period} ${rep.fiscal_year}`, reaction: fin(rep.x_1d) ? +rep.x_1d * 100 : null, lines: L };
  }
  const QN = { Q1: 1, Q2: 2, Q3: 3, Q4: 4, H1: 2, H2: 4, FY: 4 };
  const qk = (r) => (+r.fiscal_year) * 10 + (QN[r.period] || 0);

  const CSS = `
  .sr-h { font-family: var(--sans); font-size: 15px; line-height: 1.5; color: var(--text2); margin: 0 0 8px; max-width: 80ch; } .sr-h b { color: var(--text1); font-weight: 600; }
  .sr { display: grid; }
  .sr-r { display: grid; grid-template-columns: 18px minmax(130px, 1.5fr) 74px 20px 90px 124px 76px; gap: 0 10px; align-items: center; padding: 7px 0; border-top: 1px solid var(--border); font-family: var(--mono); font-size: 12px; font-variant-numeric: tabular-nums; color: var(--text1); }
  .sr-r:first-child { border-top: 0; }
  .sr-r .ar { font-size: 10px; color: var(--text4); } .sr-r .ar.u { color: var(--green); } .sr-r .ar.d { color: var(--red); }
  .sr-r .lb { color: var(--text1); min-width: 0; } .sr-r .lb small { display: block; font-size: 10px; color: var(--text3); }
  .sr-r .at { text-align: right; color: var(--text3); } .sr-r .to { text-align: center; color: var(--text4); } .sr-r .nw { font-weight: 600; white-space: nowrap; }
  .sr-r .ch { text-align: right; color: var(--text2); white-space: nowrap; } .sr-sp { display: block; width: 120px; height: 24px; }
  .sr-n { font-family: var(--mono); font-size: 10.5px; line-height: 1.6; color: var(--text3); margin-top: 9px; }
  .sr.narrow .sr-r, .sr-narrow .sr-r { grid-template-columns: 16px minmax(0, 1.3fr) 62px 14px minmax(64px, auto) 70px; } .sr-narrow .sr-sp { display: none; }
  @media (max-width: 720px) { .sr-r { grid-template-columns: 16px minmax(0, 1.4fr) 58px 12px minmax(60px, auto) 66px; font-size: 11.5px; gap: 0 7px; } .sr-r .sr-sp { display: none; } }`;

  function html(d, narrow) {
    const n = (s) => d.lines.filter((l) => l.dir === s).length;
    const head = `<p class="sr-h">Since the ${esc(d.period)} report on <b>${dl(d.date)}</b>${fin(d.reaction) ? ` (${sg(d.reaction)} against the market that day)` : ''}: ${[n(1) ? `<b>${n(1)}</b> line${n(1) > 1 ? 's' : ''} point${n(1) > 1 ? '' : 's'} up` : '', n(-1) ? `<b>${n(-1)}</b> down` : '', n(0) ? `<b>${n(0)}</b> little changed` : ''].filter(Boolean).join(', ')}.</p>`;
    return head + `<div class="sr${narrow ? ' sr-narrow' : ''}">${d.lines.map((l) => `<div class="sr-r"><span class="ar ${l.dir > 0 ? 'u' : l.dir < 0 ? 'd' : ''}" title="${l.dir > 0 ? 'points up for the share' : l.dir < 0 ? 'points down for the share' : 'little changed'}">${l.dir > 0 ? '▲' : l.dir < 0 ? '▼' : '■'}</span>
      <span class="lb">${l.lab}<small>${l.sub || ''}</small></span><span class="at">${l.at}</span><span class="to">${l.at ? '→' : ''}</span><span class="nw">${l.now}</span>${l.pts ? spark(l.pts, l.dir) : '<span class="sr-sp"></span>'}<span class="ch">${l.d}</span></div>`).join('')}</div>
      <p class="sr-n">On the left the level when it reported, then today’s. Facts, not a signal: nothing here is added up, and none of it has been graded as a forecast.</p>`;
  }
  async function render(el, isin, o = {}) {
    if (!el) return null;
    if (!document.getElementById('srCss')) { const st = document.createElement('style'); st.id = 'srCss'; st.textContent = CSS; document.head.appendChild(st); }
    const d = await collect(isin).catch((e) => { console.error('since-report', e); return null; });
    if (o.still && !o.still()) return null;                       // the drawer moved on to another company meanwhile
    if (!d || d.lines.length < 2) { el.innerHTML = ''; return null; }
    el.innerHTML = html(d, o.narrow);
    return d;
  }
  window.SinceReport = { render, collect };
})();
