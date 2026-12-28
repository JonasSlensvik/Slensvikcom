/* dossier-model.js — the dossier's Model section (T-85, 2026-12-21). For a company with a model (ENEXT worldintel/models,
   docs/nowcast.md → Models):

     the years and the next twelve months against consensus, and the value range against the price (KPI strip)
     EPS by quarter: the last reported quarters, the nowcast's quarter, the model's quarters to the end of next year,
       their ranges and consensus where analysts publish one
     the segments quarter by quarter, and what moves each quarter (pick a column)
     the drivers: every price the model reads, its level from here on, its path, and what-ifs on the three that swing
       EBITDA most, recomputed here from the model's own sensitivities:
         Δ EPS(quarter) = Δ level × (1 − share of the pricing window already seen) × MNOK per unit × the EBITDA→EPS slope
     the value: next twelve months' EPS × the company's own P/E band and × its sector's forward P/E
     below EBITDA and net debt, and the record (api.model_grade once a report grades the model; the nowcast's live
       record from api.nowcast_grade until then)

   DossierModel.render(isin) resolves to the rows, or null when the company has no model (the section stays hidden).
   Reads api.model_latest, model_daily, model_grade, nowcast_grade, company_actuals, report_calendar, latest_price. */
(function () {
  'use strict';
  const { once: safeGet } = window.INTEL;
  const $ = (id) => document.getElementById(id);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const QN = { Q1: 1, Q2: 2, Q3: 3, Q4: 4 };
  const qk = (fy, p) => fy * 10 + (QN[p] || 0);
  const qLab = (fy, p) => `${p} ${fy}`;
  const qShort = (fy, p) => `${p} ${String(fy).slice(2)}`;
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 0) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sgn = (v, dp = 0) => !fin(v) ? '—' : (+v > 0 ? '+' : +v < 0 ? '−' : '±') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const vsPct = (a, b) => fin(a) && fin(b) && +b ? (a - b) / Math.abs(b) * 100 : null;
  const pctSpan = (v, dp = 1) => v == null ? '' : `<span class="${v > 0 ? 'rp-u' : v < 0 ? 'rp-d' : ''}">${sgn(v, dp)}%</span>`;
  const dLabel = (s) => s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' }) : '—';
  const bn = (v) => !fin(v) ? '—' : `${num(+v / 1000, 1)} bn`;
  const short = (l) => String(l || '').replace(/\s*\([^)]*\)/g, '').split(',')[0].trim();
  const COL = { rep: 'rgba(164,173,191,.42)', now: 'var(--amber)', model: 'var(--ice)', cons: 'var(--text1)', wi: 'var(--purple)' };

  const S = { rows: {}, variant: null, shifts: {}, extra: 0, sc: null, sens: null, sel: null, acts: new Map(), grade: [], ngrade: [], cal: [], hist: [], price: null, isin: null, yrep: [] };
  const row = () => S.rows[S.variant];
  // the measure in the model's ebitda slot: adjusted EBITDA (Hydro) or operational EBIT (seafood, meta.metric)
  const mName = (r) => { const m = ((r && r.meta) || {}).metric; return m ? m.replace(/\s*\(.*\)\s*$/, '').replace(/^./, (c) => c.toUpperCase()) : 'Adjusted EBITDA'; };
  const mWord = (r) => { const n = mName(r); return /EBITDA/.test(n) ? 'EBITDA' : /pre-tax/i.test(n) ? 'pre-tax profit' : /EBIT/.test(n) ? 'EBIT' : 'EBITDA'; };
  const vLabel = (r, k) => { const v = ((r.meta || {}).variants || []).find((x) => x[0] === k); return (v ? v[1] : k).split(' instead')[0].replace(/\s*\(T-\d+\)/g, ''); };
  // the headline value: a bank's fair P/B, a cyclical's average-rate value (tankers: peak EPS × a P/E band overstates it),
  // the own P/E band, else the sector's
  // price tags to compare with, not what the share is worth: that question has one answer on the site, a normal year's pay (ENEXT docs/reading.md)
  const TAG = { 'fair P/B from ROE': 'the usual price for that return on equity', 'own P/E band': 'its own usual P/E', 'at average rates': 'average tanker rates' };
  const valueBand = (D) => D.pb ? ['fair P/B from ROE', D.pb] : D.cycle ? ['at average rates', D.cycle] : D.own ? ['own P/E band', D.own]
    : D.peers ? ['sector forward P/E', D.peers] : null;

  /* ── drivers, grouped by the series behind them (Hydro's alumina enters twice: into the smelters and sold) ── */
  function groups(r) {
    const g = new Map();
    for (const [k, d] of Object.entries(r.drivers || {})) {
      const key = (d.series || [k]).join('+');
      if (!g.has(key)) g.set(key, { key, ds: [] });
      g.get(key).ds.push(Object.assign({ k }, d));
    }
    for (const x of g.values()) {
      const d0 = x.ds[0];
      if (x.ds.length > 1) {                       // the labels' common start: "Alumina PAX into…" + "Alumina PAX sold…"
        let p = d0.label; for (const d of x.ds) while (p && !d.label.startsWith(p)) p = p.slice(0, -1);
        x.label = short(p.trim()) || short(d0.label);
      } else x.label = short(d0.label) + (d0.calibrate ? ' + mark-up' : '');
      if ((r.meta || {}).template === 'tankers') { x.ds.sort((a, b) => b.swing - a.swing); x.label = x.ds.length > 1 ? 'Spot rates, every class' : short(d0.label); }
      x.unit = d0.unit; x.latest = +d0.latest; x.last_obs = d0.last_obs; x.vol = +d0.vol_q || 0.1;
      x.pp = d0.unit === '%';                     // a rate (the policy rate): what-ifs in percentage points, ±1.5 in 25 bp steps
      x.step = x.pp ? 0.25 : 0.1;                 // the unit move the card quotes: +0.25 pp, or +10 %
      x.per10 = x.ds.reduce((t, d) => t + (+d.sens) * (x.pp ? x.step : (+d.latest) * x.step), 0);   // MNOK a quarter for it
      x.swing = Math.abs(x.ds.reduce((t, d) => t + (+d.sens) * (+d.latest), 0) * x.vol);            // 1σ quarterly move, MNOK
      x.range = x.pp ? 150 : Math.max(5, Math.min(50, Math.round(x.vol * 300)));      // slider: bp for a rate, else ±3σ in %
      x.guided = d0.guided; x.basis = d0.basis;
    }
    return [...g.values()].sort((a, b) => b.swing - a.swing);
  }

  /* The level a quarter's unseen days carry, which is what a move in percent scales: today's price, or the model's own path where
     it has one. Tanker rates fade from the booked quarter toward an average year and salmon follows its season; until 2026-12-27
     every quarter was scaled from the last one's level, so +10 % on Frontline's VLCC rate moved Q1 2027 by a third of what it
     should. Exact copy in radar-models.js (sensFY). */
  const knownIn = (d, lab) => d.known && fin(d.known[lab]) ? +d.known[lab] : 0;
  const levelIn = (r, d, lab) => { const p = (d.path || {})[lab]; return fin(p) && ((r.meta || {}).template === 'tankers' || knownIn(d, lab) < 0.05) ? +p : +d.latest; };

  // the oil, gas and fertiliser models carry what the futures market pays for each month ahead, not today's price (ENEXT worldintel/curves.py)
  const onCurve = (r) => Object.values(r.drivers || {}).some((d) => d.curve);

  /* ── what-ifs: Δ EBITDA and EPS per forward quarter. A shift is one number for every quarter (a slider) or one per quarter
     (a scenario); `extra` = MNOK added to each quarter's profit outside the drivers (a bank's losses in a scenario) ── */
  function whatIf(r, shifts = S.shifts, extra = shifts === S.shifts ? S.extra : 0) {
    const slope = +((r.below || {}).eps_per_mnok) || 0;
    const dE = r.quarters.map((q, i) => Array.isArray(extra) ? extra[i] || 0 : extra || 0);
    for (const g of groups(r)) {
      for (const d of g.ds) r.quarters.forEach((q, i) => {
        const sh = shifts['d:' + d.k] != null ? shifts['d:' + d.k] : shifts[g.key];      // a scenario can set each ship class by itself
        if (!sh) return;
        if (i === 0 && d.guided) return;                        // the company guided this level for the next quarter
        const lab = qLab(q.fy, q.period), s = Array.isArray(sh) ? sh[i] || 0 : sh;
        dE[i] += (g.pp ? s : s * levelIn(r, d, lab)) * (1 - knownIn(d, lab)) * (+d.sens);
      });
    }
    return dE.map((e) => ({ ebitda: e, eps: e * slope }));
  }
  const active = () => !!S.extra || Object.values(S.shifts).some((v) => Array.isArray(v) ? v.some((x) => x) : v);
  const meanOf = (v) => Array.isArray(v) ? v.reduce((a, b) => a + b, 0) / v.length : v || 0;

  function derived(r, wi) {
    const years = (r.years || []).map((y) => {
      const d = r.quarters.reduce((t, q, i) => t + (q.fy === y.fy ? wi[i].eps : 0), 0);
      return Object.assign({}, y, { eps_w: +y.eps + d, d });
    });
    const n = Math.min(4, r.quarters.length), dN = wi.slice(0, n).reduce((t, x) => t + x.eps, 0);
    const ntm = +r.ntm.eps + dN, v = r.value || {};
    const band = (b) => b ? { low: ntm * b.p25, mid: ntm * b.p50, high: ntm * b.p75 } : null;
    const f = v.pb_fair, coe = f && f.coe / 100, g = f && f.g / 100, roe = f ? ntm / f.bvps : null;
    const fair = (k) => roe > g ? (roe - g) / (k - g) * f.bvps : null;
    const pb = f && fair(coe) != null ? { low: fair(coe + 0.01), mid: fair(coe), high: fair(coe - 0.01), roe, mult: (roe - g) / (coe - g) } : null;
    // a cyclical (value.cycle, the tanker template): a year at a whole cycle's average rates × the sector's P/E, plus what the
    // horizon's quarters (what-ifs included) earn above that
    const c = v.cycle, pe = v.peers_pe;
    const excess = c && c.eps_q ? r.quarters.reduce((t, q, i) => t + (+q.eps + wi[i].eps - (+c.eps_q[qLab(q.fy, q.period)] || 0)), 0) : null;
    const cycle = c && pe && fin(+c.eps_year) && fin(excess) ? { low: c.eps_year * pe.p25 + excess, mid: c.eps_year * pe.p50 + excess,
      high: c.eps_year * pe.p75 + excess, excess } : null;
    return { years, ntm, dN, own: band(v.own_band), peers: band(v.peers_pe), pb, cycle };
  }

  /* ── the KPI strip ── */
  function kpis(r, D) {
    const price = S.price != null ? S.price : (r.value || {}).price;
    const tag = active() ? ' <span class="md-wtag">what-if</span>' : '';
    const k = [];
    for (const y of D.years) {
      const gap = vsPct(y.eps_w, y.consensus_eps);
      k.push([`FY${y.fy} EPS`, num(y.eps_w, 2) + tag,
        `${fin(y.consensus_eps) ? `consensus ${num(y.consensus_eps, 2)} ${pctSpan(gap)}` : 'no consensus'} · ${y.quarters_actual ? `${y.quarters_actual} reported + model` : `${num(+y.eps_low + y.d, 2)}–${num(+y.eps_high + y.d, 2)}`}`]);
    }
    k.push(['Next 12 months EPS', num(D.ntm, 2) + tag, `${esc((r.ntm.quarters || [])[0] || '')} – ${esc((r.ntm.quarters || []).slice(-1)[0] || '')}${price && D.ntm > 0 ? ` · P/E ${num(price / D.ntm, 1)}× at ${num(price, 2)}` : ''}`]);
    const vb = valueBand(D);
    if (vb) k.push([`At ${TAG[vb[0]] || 'its peers’ usual P/E'}`, `${num(vb[1].low, 0)}–${num(vb[1].high, 0)}${tag}`, `NOK, to compare with: the share costs ${num(price, 2)}`]);
    const nd = (r.net_debt || []).slice(-1)[0], nd0 = (r.below || {}).net_debt;
    if (nd) k.push([`Net debt · end ${nd.fy}`, bn(nd.net_debt), `from ${bn(nd0)} at the last report`]);
    return `<div class="kpi-strip md-kpis">${k.map(([l, v, s]) => `<div class="kpi"><div class="kpi-label">${l}</div><div class="kpi-value">${v}</div><div class="kpi-sub">${s}</div></div>`).join('')}</div>`;
  }

  /* ── EPS by quarter: reported, the nowcast's quarter, the model's; ranges, consensus, what-if ── */
  function columns(r, wi, nRep = 6) {
    const f0 = qk(r.quarters[0].fy, r.quarters[0].period);
    const rep = [...S.acts.values()].filter((a) => qk(a.fy, a.period) < f0 && fin(a.adj_eps)).sort((a, b) => qk(a.fy, a.period) - qk(b.fy, b.period)).slice(-nRep);
    const ng = (fy, p) => S.ngrade.find((g) => g.fiscal_year === fy && g.period === p && g.variant === S.variant) || S.ngrade.find((g) => g.fiscal_year === fy && g.period === p);
    let cols = rep.map((a) => ({ fy: a.fy, period: a.period, kind: 'reported', eps: +a.adj_eps, ebitda: a.adj_ebitda, at: a.reported_at, g: ng(a.fy, a.period) }));
    if (cols.length < 2) cols = S.yrep.filter((y) => qk(y.fy, y.period) < f0).slice(-nRep).map((y) => ({ fy: y.fy, period: y.period, kind: 'reported',
      eps: y.eps, at: y.at, yahoo: y, g: ng(y.fy, y.period) }));
    r.quarters.forEach((q, i) => cols.push({ fy: q.fy, period: q.period, kind: q.kind, eps: +q.eps, lo: +q.eps_low, hi: +q.eps_high, ebitda: q.ebitda,
      elo: q.low, ehi: q.high, cons: fin(q.consensus_eps) ? +q.consensus_eps : null, bridge: q.eps_bridge, wi: active() ? +q.eps + wi[i].eps : null, i }));
    return cols;
  }
  function niceStep(span) { const raw = span / 4, m = Math.pow(10, Math.floor(Math.log10(raw))), n = raw / m; return (n < 1.5 ? 1 : n < 3 ? 2 : n < 7 ? 5 : 10) * m; }
  function barPath(x, w, y0, y1) {                             // rounded at the data end, square on the baseline
    const up = y1 < y0, h = Math.abs(y1 - y0), r = Math.min(4, w / 2, h);
    if (h < 0.5) return '';
    return up ? `M${x},${y0}V${y1 + r}Q${x},${y1} ${x + r},${y1}H${x + w - r}Q${x + w},${y1} ${x + w},${y1 + r}V${y0}Z`
      : `M${x},${y0}V${y1 - r}Q${x},${y1} ${x + r},${y1}H${x + w - r}Q${x + w},${y1} ${x + w},${y1 - r}V${y0}Z`;
  }
  function epsChart(cols, W) {
    const H = W < 520 ? 250 : 290, L = 38, R = 10, T = 40, B = 30;
    const vals = cols.flatMap((c) => [c.eps, c.lo, c.hi, c.cons, c.wi, c.g && +c.g.nowcast_eps]).filter(fin).map(Number);
    let v0 = Math.min(0, ...vals), v1 = Math.max(...vals); const st = niceStep(v1 - v0 || 1);
    v0 = Math.floor(v0 / st) * st; v1 = Math.ceil((v1 * 1.04) / st) * st;
    const Y = (v) => T + (1 - (v - v0) / (v1 - v0)) * (H - T - B), bw = (W - L - R) / cols.length, w = Math.max(6, Math.min(26, bw * 0.46));
    const narrow = bw < 40;                                  // phones: the consensus mark sits on the bar, labels on two lines
    const X = (i) => L + bw * i + bw / 2;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="EPS by quarter: reported, nowcast and model, with consensus">`;
    for (let v = v0; v <= v1 + 1e-9; v += st) s += `<line x1="${L}" x2="${W - R}" y1="${Y(v).toFixed(1)}" y2="${Y(v).toFixed(1)}" class="rp-grid"${Math.abs(v) < 1e-9 ? ' style="stroke:rgba(255,255,255,.16)"' : ''}/><text x="${L - 6}" y="${(Y(v) + 3).toFixed(1)}" text-anchor="end" fill="var(--text4)" font-size="9.5">${num(v, st < 1 ? 1 : 0)}</text>`;
    const fi = cols.findIndex((c) => c.kind !== 'reported');
    if (fi > 0) {
      const xd = L + bw * fi;
      s += `<line x1="${xd}" x2="${xd}" y1="2" y2="${H - B + 4}" stroke="rgba(255,255,255,.18)" stroke-dasharray="3 3"/>` +
        `<text x="${xd - 6}" y="10" text-anchor="end" fill="var(--text4)" font-size="9" letter-spacing=".12em">REPORTED</text>` +
        `<text x="${xd + 6}" y="10" fill="var(--text4)" font-size="9" letter-spacing=".12em">FORECAST</text>`;
    }
    cols.forEach((c, i) => {
      const x = X(i), fill = c.kind === 'reported' ? COL.rep : c.kind === 'nowcast' ? COL.now : COL.model;
      s += `<path d="${barPath(x - w / 2, w, Y(0), Y(c.eps))}" fill="${fill}"${c.kind === 'model' ? ' fill-opacity=".62"' : c.kind === 'nowcast' ? ' fill-opacity=".85"' : ''}/>`;
      if (fin(c.lo) && fin(c.hi)) s += `<line x1="${x}" x2="${x}" y1="${Y(c.lo).toFixed(1)}" y2="${Y(c.hi).toFixed(1)}" stroke="var(--text2)" stroke-width="2"/>` +
        `<line x1="${x - 4}" x2="${x + 4}" y1="${Y(c.lo).toFixed(1)}" y2="${Y(c.lo).toFixed(1)}" stroke="var(--text2)" stroke-width="2"/><line x1="${x - 4}" x2="${x + 4}" y1="${Y(c.hi).toFixed(1)}" y2="${Y(c.hi).toFixed(1)}" stroke="var(--text2)" stroke-width="2"/>`;
      const cons = c.cons != null ? c.cons : c.g && fin(c.g.consensus_eps) ? +c.g.consensus_eps : null;
      if (cons != null) { const y = Y(cons), cx = narrow ? x : x + w / 2 + 6; s += `<path d="M${cx},${y - 5}l5,5l-5,5l-5,-5z" fill="${COL.cons}" stroke="var(--bg1)" stroke-width="2"/>`; }
      if (c.g && fin(c.g.nowcast_eps)) s += `<line x1="${x - w / 2 - 3}" x2="${x + w / 2 + 3}" y1="${Y(+c.g.nowcast_eps).toFixed(1)}" y2="${Y(+c.g.nowcast_eps).toFixed(1)}" stroke="${COL.now}" stroke-width="2"/>`;
      if (c.wi != null) s += `<line x1="${x}" x2="${x}" y1="${Y(c.eps).toFixed(1)}" y2="${Y(c.wi).toFixed(1)}" stroke="${COL.wi}" stroke-width="1.5" stroke-dasharray="2 2"/><circle cx="${x}" cy="${Y(c.wi).toFixed(1)}" r="4.5" fill="var(--bg1)" stroke="${COL.wi}" stroke-width="2"/>`;
      const top = Math.min(Y(c.eps), fin(c.hi) ? Y(c.hi) : Y(c.eps), narrow && cons != null ? Y(cons) - 5 : Infinity);   // above the diamond on phones
      if (c.kind !== 'reported' || i === fi - 1) s += `<text x="${x}" y="${(top - 6).toFixed(1)}" text-anchor="middle" fill="var(--text2)" font-size="${narrow ? 9 : 10}">${num(c.eps, 2)}</text>`;
      const lc = c.kind === 'reported' ? 'var(--text4)' : 'var(--text2)';
      s += (narrow ? `<text x="${x}" y="${H - B + 13}" text-anchor="middle" fill="${lc}" font-size="9">${c.period}</text><text x="${x}" y="${H - B + 24}" text-anchor="middle" fill="var(--text4)" font-size="8.5">${String(c.fy).slice(2)}</text>`
        : `<text x="${x}" y="${H - B + 16}" text-anchor="middle" fill="${lc}" font-size="9.5">${qShort(c.fy, c.period)}</text>`) +
        `<rect class="md-hit" data-i="${i}" x="${L + bw * i}" y="${T - 12}" width="${bw}" height="${H - T - B + 16}" fill="transparent"/>`;
    });
    return s + '</svg>';
  }
  function tip(c, r) {
    const head = `<b>${qLab(c.fy, c.period)}</b> · ${c.kind === 'reported' ? `reported ${dLabel(c.at)}` : c.kind === 'nowcast' ? 'nowcast, the next report' : 'model'}`;
    if (c.kind === 'reported' && c.yahoo) return `${head}<br>Reported EPS <b>${num(c.eps, 2)}</b> <small>(Yahoo${c.yahoo.fx ? `: ${esc(c.yahoo.ccy)} ${num(c.yahoo.raw, 2)} at today's ${esc(c.yahoo.ccy)}/NOK ${num(c.yahoo.fx, 2)}` : ''})</small>`;
    if (c.kind === 'reported') return `${head}<br>Adjusted EPS <b>${num(c.eps, 2)}</b><br>${mName(r)} ${num(c.ebitda)} MNOK` +
      (c.g ? `<br>Nowcast frozen ${dLabel(c.g.frozen_asof)}: ${num(c.g.nowcast_eps, 2)}<br>Consensus then: ${num(c.g.consensus_eps, 2)}` : '');
    return `${head}<br>EPS <b>${num(c.eps, 2)}</b> (${num(c.lo, 2)}–${num(c.hi, 2)})<br>P&amp;L bridge ${num(c.bridge, 2)}<br>${mName(r)} ${num(c.ebitda)} MNOK (${num(c.elo)}–${num(c.ehi)})` +
      `<br>Consensus ${c.cons != null ? num(c.cons, 2) : 'none published'}${c.wi != null ? `<br><span style="color:var(--purple)">What-if ${num(c.wi, 2)} (${sgn(c.wi - c.eps, 2)})</span>` : ''}`;
  }

  /* ── the years against consensus (same strip as the nowcast's) ── */
  function yearStrips(D) {
    const rows = [];
    for (const y of D.years) {
      rows.push({ label: `FY${y.fy} model`, lo: +y.eps_low, hi: +y.eps_high, mid: +y.eps, fill: 'color-mix(in srgb, var(--ice) 30%, transparent)', dot: COL.model, text: num(y.eps, 2) });
      if (active()) rows.push({ label: '· what-if', lo: +y.eps_low + y.d, hi: +y.eps_high + y.d, mid: y.eps_w, fill: 'color-mix(in srgb, var(--purple) 26%, transparent)', dot: COL.wi, text: num(y.eps_w, 2) });
      if (fin(y.consensus_eps)) rows.push({ label: `consensus`, mid: +y.consensus_eps, dot: COL.cons, text: `${num(y.consensus_eps, 2)}<small>${y.consensus_n || '?'} analysts</small>` });
    }
    const vals = rows.flatMap((r) => [r.lo, r.hi, r.mid]).filter(fin);
    const lo = Math.min(...vals), hi = Math.max(...vals), pad = (hi - lo) * 0.06 || 0.1;
    const x = (v) => (((v - lo + pad) / (hi - lo + 2 * pad)) * 100).toFixed(2);
    return `<div class="rp-strip">${rows.map((r) => `<div class="rp-strip-row"><span class="lab">${r.label}</span><span class="trk">${fin(r.lo) && fin(r.hi) ? `<i class="rng" style="left:${x(r.lo)}%;width:${(x(r.hi) - x(r.lo)).toFixed(2)}%;background:${r.fill}"></i>` : ''}<b class="mid" style="left:${x(r.mid)}%;background:${r.dot}"></b></span><span class="v">${r.text}</span></div>`).join('')}
      <div class="rp-strip-axis"><span>${lo.toFixed(2)}</span><span>EPS, NOK</span><span>${hi.toFixed(2)}</span></div></div>`;
  }

  /* ── the value: NTM EPS × the own band and × the sector's forward P/E, against the price ── */
  function valueStrips(r, D) {
    const v = r.value || {}, price = S.price != null ? S.price : v.price, rows = [];
    if (D.pb) rows.push({ label: 'Fair P/B from ROE', sub: `ROE ${num(100 * D.pb.roe, 1)}% · CoE ${num(v.pb_fair.coe, 1)} ± 1 · g ${num(v.pb_fair.g, 1)} → ${num(D.pb.mult, 2)}× book ${num(v.pb_fair.bvps, 0)}`, b: D.pb });
    const hz = (r.meta || {}).horizon || [];
    if (D.cycle) rows.push({ label: `At ${v.cycle.span || '2025–26'} average rates`, sub: `EPS ${num(v.cycle.eps_year, 2)} a year × ${num(v.peers_pe.p25, 1)}–${num(v.peers_pe.p75, 1)}× · + the boom ${D.cycle.excess >= 0 ? '+' : '−'}${num(Math.abs(D.cycle.excess), 0)} to ${esc(hz.slice(-1)[0] || 'the horizon')}`, b: D.cycle });
    if (D.own) rows.push({ label: 'Own P/E band', sub: `${v.own_band.n} quarter-ends · ${num(v.own_band.p25, 1)}–${num(v.own_band.p75, 1)}×`, b: D.own });
    if (D.peers) rows.push({ label: 'Sector forward P/E', sub: `${v.peers_pe.n} ${esc(v.peers_pe.sector)} peers · ${num(v.peers_pe.p25, 1)}–${num(v.peers_pe.p75, 1)}×${D.cycle ? ' · on peak-rate EPS' : ''}`, b: D.peers });
    // a guided dividend (value.dividend, the energy template): the cash the company says it pays, against today's price
    const dv = v.dividend && fin(+v.dividend.dps) ? v.dividend : null;
    const divNote = dv ? `<div class="rp-note"><b>Dividend, as guided:</b> ${num(+dv.dps, 2)} NOK a share over the next year` +
      `${fin(price) && price > 0 ? `, a yield of <b>${num(100 * dv.dps / price, 1)}%</b> at ${num(price, 2)}` : ''}` +
      `${fin(+dv.payout_ntm) ? `, ${num(100 * dv.payout_ntm, 0)}% of the next twelve months' EPS` : ''}.${dv.basis ? ` Basis: ${esc(dv.basis)}.` : ''}</div>` : '';
    if (!rows.length) return '<div class="empty-note">No multiple band yet.</div>' + divNote;
    const vals = rows.flatMap((x) => [x.b.low, x.b.high]).concat(fin(price) ? [+price] : []);
    const lo = Math.min(...vals), hi = Math.max(...vals), pad = (hi - lo) * 0.08 || 1;
    const x = (q) => (((q - lo + pad) / (hi - lo + 2 * pad)) * 100).toFixed(2);
    return `<div class="rp-strip md-val">${rows.map((o) => `<div class="rp-strip-row"><span class="lab">${o.label}<small>${o.sub}</small></span><span class="trk">` +
      `<i class="rng" style="left:${x(o.b.low)}%;width:${(x(o.b.high) - x(o.b.low)).toFixed(2)}%;background:color-mix(in srgb, var(--ice) 32%, transparent)"></i>` +
      `<b class="mid" style="left:${x(o.b.mid)}%;background:var(--ice)"></b>${fin(price) ? `<b class="md-px" style="left:${x(price)}%"></b>` : ''}</span>` +
      `<span class="v">${num(o.b.low, 0)}–${num(o.b.high, 0)}<small>mid ${num(o.b.mid, 0)}</small></span></div>`).join('')}
      <div class="rp-strip-axis"><span>${num(lo, 0)}</span><span>NOK per share</span><span>${num(hi, 0)}</span></div></div>
      <div class="rp-note">${D.pb ? `Fair P/B: (ROE − g) / (CoE − g) on the next twelve months' ROE, at a cost of equity of ${num(v.pb_fair && v.pb_fair.coe, 1)} % and growth of ${num(v.pb_fair && v.pb_fair.g, 1)} %; the range at CoE ± 1 pp. ` : ''}${D.cycle ? `Average rates: ${esc(v.cycle.basis || '')}. Spot rates mean-revert, so the market won't pay a full multiple for peak-rate earnings: it pays the usual multiple on an average year plus the boom's extra earnings once. ` : ''}P/E ranges: next twelve months' EPS ${num(D.ntm, 2)} × the 25th–75th percentile P/E; blue tick the middle, white tick the price, ${num(price, 2)}.</div>${divNote}`;
  }

  /* ── the segments, quarter by quarter ── */
  function segTable(r, wi) {
    const segs = (r.meta && r.meta.segments) || Object.keys(r.quarters[0].segments || {}).map((k) => [k, k]);
    const f0 = qk(r.quarters[0].fy, r.quarters[0].period);
    const rep = [...S.acts.values()].filter((a) => qk(a.fy, a.period) < f0).sort((a, b) => qk(a.fy, a.period) - qk(b.fy, b.period)).slice(-2);
    const cs = rep.map((a) => ({ lab: qShort(a.fy, a.period), kind: 'reported', seg: (k) => a.segs[k], ebitda: a.adj_ebitda, eps: a.adj_eps, act: a }))
      .concat(r.quarters.map((q, i) => ({ lab: qShort(q.fy, q.period), kind: q.kind, i, seg: (k) => (q.segments || {})[k], ebitda: q.ebitda, eps: q.eps, bridge: q.eps_bridge, cons: q.consensus_eps })));
    const th = cs.map((c) => c.kind === 'reported' ? `<th class="num">${c.lab}<br><small>reported</small></th>`
      : `<th class="num fwd${S.sel === c.i ? ' sel' : ''}"><button data-q="${c.i}" aria-pressed="${S.sel === c.i}">${c.lab}<br><small>${c.kind === 'nowcast' ? 'nowcast' : 'model'} ▾</small></button></th>`).join('');
    const td = (c, v, dp = 0) => `<td class="num${c.kind !== 'reported' && S.sel === c.i ? ' sel' : ''}">${num(v, dp)}</td>`;
    let s = `<div class="md-tbl-wrap"><table class="rp-tbl md-tbl"><thead><tr><th>MNOK</th>${th}</tr></thead><tbody>`;
    for (const [k, name] of segs) s += `<tr><td class="nm">${esc(name)}</td>${cs.map((c) => td(c, c.seg(k))).join('')}</tr>`;
    s += `<tr class="tot"><td class="nm">${esc(mName(r))}</td>${cs.map((c) => td(c, c.ebitda)).join('')}</tr>`;
    const ccy = (r.meta || {}).reported_currency || 'NOK', has = (k) => r.quarters.some((q) => fin(q[k]));
    // reported quarters fill the per-kg lines from company_actuals where it holds them (the seafood actuals, T-90)
    const ACT = { harvest_kt: 'volume:harvest', ebit_kg: 'realized:ebit_kg' };
    const repV = (c, k) => ACT[k] && c.act && fin(c.act[ACT[k]]) ? c.act[ACT[k]] : null;
    const qline = (k, label, dp) => has(k) ? `<tr><td class="k">${label}</td>${cs.map((c) => c.kind === 'reported' ? (repV(c, k) != null ? td(c, repV(c, k), dp) : '<td></td>') : td(c, r.quarters[c.i][k], dp)).join('')}</tr>` : '';
    s += qline('harvest_kt', 'Harvest, thousand tonnes', 1) + qline('ebit_kg', `EBIT per kg, ${esc(ccy)}`, 2) + qline('ssb', 'Salmon price (SSB), NOK/kg', 2);
    s += `<tr class="tot"><td class="nm">EPS, NOK</td>${cs.map((c) => td(c, c.eps, 2)).join('')}</tr>`;
    s += `<tr><td class="k">EPS via the P&amp;L bridge</td>${cs.map((c) => c.kind === 'reported' ? '<td></td>' : td(c, c.bridge, 2)).join('')}</tr>`;
    s += `<tr><td class="k">Consensus EPS</td>${cs.map((c) => c.kind === 'reported' ? '<td></td>' : td(c, c.cons, 2)).join('')}</tr>`;
    if (active()) s += `<tr><td class="k" style="color:var(--purple)">EPS, what-if</td>${cs.map((c) => c.kind === 'reported' ? '<td></td>' : td(c, +c.eps + wi[c.i].eps, 2)).join('')}</tr>`;
    return s + '</tbody></table></div>';
  }
  function bridge(r) {
    const i = S.sel, q = r.quarters[i];
    if (!q) return '';
    const prev = i === 0 ? (q.base || 'the last report') : `${qLab(r.quarters[i - 1].fy, r.quarters[i - 1].period)}`;
    const prevE = i === 0 ? null : r.quarters[i - 1].ebitda;
    const segName = Object.fromEntries((r.meta && r.meta.segments) || []);
    const its = (q.items || []).slice().sort((a, b) => Math.abs(b.mnok) - Math.abs(a.mnok));
    const mx = Math.max(1, ...its.map((x) => Math.abs(x.mnok)));
    const one = (x) => {
      const w = (Math.abs(x.mnok) / mx) * 50;
      const bar = x.mnok > 0 ? `<i style="left:50%;width:${w.toFixed(1)}%;background:var(--green)"></i>` : `<i style="right:50%;width:${w.toFixed(1)}%;background:var(--red)"></i>`;
      return `<div class="rp-ev"><span class="l">${esc(x.item)}<small>${esc(segName[x.segment] || x.segment)}${x.basis ? ' · ' + esc(x.basis) : ''}</small></span><span class="t">${bar}</span><span class="v">${sgn(x.mnok)}</span></div>`;
    };
    const rest = its.slice(8), rows = its.slice(0, 8).map(one).join('') + (rest.length
      ? `<details class="md-more"><summary>${rest.length} smaller item${rest.length > 1 ? 's' : ''}, ${sgn(rest.reduce((t, x) => t + x.mnok, 0))} MNOK together</summary>${rest.map(one).join('')}</details>` : '');
    return `<div class="md-bridge"><div class="rp-h"><b>What moves ${qLab(q.fy, q.period)}</b><span>from ${esc(prev)}${prevE != null ? ` (${num(prevE)} MNOK)` : ''} to ${num(q.ebitda)} MNOK ${esc(mName(r).toLowerCase())} · MNOK${q.kind === 'nowcast' ? ' · the nowcast: guidance, prices and judgment, each with its basis' : ' · the model: price changes, seasonality, one-offs reversed'}</span></div>${rows || '<div class="empty-note">No items.</div>'}</div>`;
  }

  /* ── drivers and what-ifs ── */
  // +10 % (a rate +0.25 pp) on the average forward quarter, MNOK; and "397 → 119" for a driver whose path moves by itself
  const per10 = (r, g) => { const Q = r.quarters.slice(1); return Q.reduce((t, q) => t + g.ds.reduce((a, d) => a + (+d.sens) * (g.pp ? g.step : levelIn(r, d, qLab(q.fy, q.period)) * g.step), 0), 0) / Math.max(1, Q.length); };
  const fades = (r, g) => { const tk = (r.meta || {}).template === 'tankers'; if (!(tk || g.ds[0].curve) || r.quarters.length < 3) return ''; const L = r.quarters.slice(1).map((q) => levelIn(r, g.ds[0], qLab(q.fy, q.period))), dp = L[0] < 20 ? 2 : 0; return `${tk ? ((g.ds[0].items || [{}])[0].segment || '') + ' ' : ''}${num(L[0], dp)} → ${num(L[L.length - 1], dp)}`; };
  // what the slider stands on when a scenario has set the classes one by one: their average move
  const shiftOf = (g) => { const own = g.ds.map((d) => S.shifts['d:' + d.k]).filter((v) => v != null); return own.length ? own[0].map((_, i) => own.reduce((t, v) => t + v[i], 0) / own.length) : S.shifts[g.key] || 0; };

  /* ═══ SCENARIOS (T-98, 2026-12-27; from Stereo's levers) ═══════════════════════════════════════════════════════════════════
     Named sets of moves, each defined by data and saying where it comes from, so a reader needn't know what to put on the
     sliders. Every row shows next year's EPS and the value it gives; a click applies it to the whole section.
       priced goods (Hydro, salmon, oil and gas): the prices on the day the company last reported · last year's, quarter by quarter ·
         the product's 12-month low and high (inputs and currencies left at today's)
       tankers: the booked quarter's rates for the whole horizon · an average year (a whole cycle's, in today's money) · 2025's own
         reported rates, quarter by quarter (api.shipping_guidance)
       banks: two cuts, one more hike, loan losses at the bank's worst quarter on record (api.bank_metrics), the cuts and the losses
     A scenario's shift per quarter = its level ÷ the level the quarter carries − 1 (levelIn), so the seen part of a quarter stays. */
  const SC = { variant: null, list: null };
  const lastOn = (h, d, n = 1) => { const v = h.filter((p) => p[0] <= d).slice(-n); return v.length ? v.reduce((a, p) => a + p[1], 0) / v.length : null; };
  const QS = { Q1: ['01-01', '03-31'], Q2: ['04-01', '06-30'], Q3: ['07-01', '09-30'], Q4: ['10-01', '12-31'] };
  async function buildScenarios(r) {
    const tpl = (r.meta || {}).template, G = groups(r), Q = r.quarters, labs = Q.map((q) => qLab(q.fy, q.period)), out = [], I = encodeURIComponent(S.isin);
    const today = r.asof_date, back = (d, n) => new Date(Date.parse(d + 'T00:00:00Z') - n * 864e5).toISOString().slice(0, 10);
    if (tpl === 'bank') {
      const g = G.find((x) => x.pp); if (!g) return [];
      const m = ((await safeGet(`bank_metrics?ticker=eq.${encodeURIComponent(r.ticker)}&metric=eq.impairment_losses&select=period,value,status&order=period.desc`)) || []).filter((x) => fin(x.value) && x.status !== 'disputed');
      const cut = { [g.key]: -0.5 }, lvl = (d) => `${num(g.latest + d, 2)} %`;
      out.push({ id: 'cut', name: 'Norges Bank cuts twice', src: `the policy rate at ${lvl(-0.5)} from here on`, shifts: cut });
      out.push({ id: 'hike', name: 'One more hike', src: `the policy rate at ${lvl(0.25)}`, shifts: { [g.key]: 0.25 } });
      const w = m.slice().sort((a, b) => b.value - a.value)[0];
      if (w && m.length >= 6 && w.value > 0) {
        const extra = Q.map((q, i) => i === 0 ? 0 : Math.min(0, -w.value - (+(q.segments || {}).LOSS || 0))), first = m[m.length - 1].period;
        if (extra.some((x) => x < 0)) {
          const src = `${num(w.value, w.value < 20 ? 1 : 0)} MNOK a quarter, as in ${w.period.replace(/(\d+)(Q\d)/, '$2 $1')}: its worst quarter in our record, which starts in ${first.replace(/(\d+)(Q\d)/, '$2 $1')}`;
          out.push({ id: 'loss', name: 'Loan losses at their worst', src, shifts: {}, extra });
          out.push({ id: 'both', name: 'Two cuts and those losses', src: 'both of the above', shifts: cut, extra });
        }
      }
      return out;
    }
    if (tpl === 'tankers') {
      const D = G.flatMap((g) => g.ds), cls = (d) => (d.items || [{}])[0].segment, set = (f) => { const sh = {}; for (const d of D) { const v = f(cls(d), d); if (!v) return null; sh['d:' + d.k] = Q.map((q, i) => i === 0 ? 0 : v[i] / levelIn(r, d, labs[i]) - 1); } return sh; };
      const usd = (k) => '$' + num(k * 1000, 0), names = D.map(cls), avg = ((r.value || {}).cycle || {}).spot_avg || {};
      const hold = set((c, d) => { const v = +(d.path || {})[labs[0]]; return fin(v) ? Q.map(() => v) : null; });
      if (hold) out.push({ id: 'hold', name: `${labs[0].slice(0, 2)}’s rates last all next year`, src: D.map((d) => `${cls(d)} ${usd(+(d.path || {})[labs[0]])}`).join(', ') + ' a day', shifts: hold });
      const av = set((c) => fin(avg[c]) ? Q.map(() => avg[c] / 1000) : null);
      if (av) out.push({ id: 'avg', name: 'An average year from now on', src: names.map((c) => `${c} $${num(avg[c], 0)}`).join(', ') + ` a day, the average of ${((r.value || {}).cycle || {}).span || '2025–26'} in today’s money`, shifts: av });
      const h = await safeGet(`shipping_guidance?ticker=eq.${encodeURIComponent(r.ticker)}&reported_tce=not.is.null&select=segment,reported_q,reported_tce`) || [];
      const at = (c, p) => { const x = h.find((q) => q.segment === c && q.reported_q === `2025${p}`); return x ? +x.reported_tce / 1000 : null; };
      const y25 = set((c) => { const v = Q.map((q) => at(c, q.period)); return v.slice(1).every(fin) ? v.map((x) => x || 0) : null; });
      if (y25) out.push({ id: 'y25', name: '2025’s rates again', src: `what it reported, quarter by quarter: ${names.map((c) => `${c} ${usd(at(c, 'Q1'))} in Q1`).join(', ')}`, shifts: y25 });
      return out;
    }
    // priced goods: the World page's own history behind each driver
    const raw = (d) => (d.series || []).filter((x) => !x.startsWith('api.')), ids = [...new Set(G.flatMap((g) => g.ds.flatMap(raw)))];
    const [hist, rep] = await Promise.all([safeGet(`rpc/world_history?ids=${encodeURIComponent('{' + ids.join(',') + '}')}&since=${back(today, 640)}`), safeGet(`report_reactions?isin=eq.${I}&order=report_session.asc`)]);
    if (!hist || !hist.length) return [];
    const H = Object.fromEntries(hist.map((x) => [x.series_id, x.dates.map((d, i) => [d, x.vals[i]]).filter((p) => fin(p[1])).map((p) => [p[0], +p[1]])]));
    const smooth = tpl === 'energy' ? 10 : 1;                    // the energy models carry a ten-session average forward
    const lev = (d, on) => { const [a, b] = raw(d); const x = lastOn(H[a] || [], on, smooth), y = b ? lastOn(H[b] || [], on, smooth) : 1; return x != null && y ? x / y : null; };
    const avgIn = (d, a0, a1) => { const [a, b] = raw(d), v = (H[a] || []).filter((p) => p[0] >= a0 && p[0] <= a1 && p[0] <= today); if (v.length < (/^nor\./.test(a) ? 3 : 10)) return null; const y = b ? lastOn(H[b] || [], a1, 60) : 1; return v.reduce((t, p) => t + p[1], 0) / v.length / y; };
    // a level in the model's terms: a calibrated driver sits a fixed mark-up above its series
    const model = (d, x) => { const now = lev(d, today); return x == null || now == null ? null : d.calibrate ? +d.latest + (x - now) : x * (+d.latest / now); };
    // `season` = the scenario states the quarter's own level; otherwise it scales whatever path the quarter has (salmon's season stays)
    const cv = onCurve(r), make = (f, pickG, own) => { const season = own || cv, sh = {}, txt = []; for (const g of G) { if (pickG && !pickG(g)) continue; const d = g.ds[0], v = Q.map((q, i) => { const x = model(d, f(d, q, i)); return x == null ? 0 : x / (season ? levelIn(r, d, labs[i]) : +d.latest) - 1; });
      if (v.some((x) => Math.abs(x) > 0.004)) { sh[g.key] = v; const k = v.length > 1 ? 1 : 0; txt.push([g, season ? levelIn(r, d, labs[k]) * (1 + v[k]) : +d.latest * (1 + v[k])]); } } return { sh, txt }; };
    const say = (t) => t.slice(0, 4).map(([g, x]) => `${esc(g.label.replace(/ \+ mark-up$/, '').replace(/ \(.*\)$/, ''))} ${num(x, x < 20 ? 2 : 0)}`).join(', ');
    const last = (rep || []).filter((x) => x.report_session && x.report_session < today).slice(-1)[0];
    if (cv) {                                                      // the base is the futures curve, so "today's price, held flat" is a scenario like the others
      const m = make((d) => lev(d, today)); if (Object.keys(m.sh).length) out.push({ id: 'flat', name: 'Today’s prices, held flat', src: say(m.txt), shifts: m.sh });
      const sh = {}, txt = []; for (const g of G) { const d = g.ds[0], v = d.rep && Q.map((q, i) => fin(d.rep[labs[i]]) ? d.rep[labs[i]] / levelIn(r, d, labs[i]) - 1 : 0); if (!v || !v.some((x) => Math.abs(x) > .004)) continue; sh[g.key] = v; const L = Q.map((q, i) => d.rep[labs[i]]).slice(1); txt.push(`${esc(g.label.replace(/ \(.*\)$/, ''))} ${num(L[0], L[0] < 20 ? 2 : 0)} → ${num(L[L.length - 1], L[0] < 20 ? 2 : 0)}`); }
      const on = G.map((g) => g.ds[0].rep_date).filter(Boolean)[0]; if (Object.keys(sh).length) out.push({ id: 'rep', name: `What the market paid when it last reported, ${dLabel(on)}`, src: txt.join(', '), shifts: sh });
    }
    if (last && !cv) { const m = make((d) => lev(d, last.report_session)); if (Object.keys(m.sh).length) out.push({ id: 'rep', name: `Prices when it last reported, ${dLabel(last.report_session)}`, src: say(m.txt), shifts: m.sh }); }
    const ly = make((d, q) => { const [a, b] = QS[q.period] || []; return a ? avgIn(d, `${q.fy - 1}-${a}`, `${q.fy - 1}-${b}`) : null; }, null, true);
    if (Object.keys(ly.sh).length) out.push({ id: 'ly', name: 'Last year’s prices, quarter by quarter', src: `${labs[1] || labs[0]} at ${say(ly.txt)}`, shifts: ly.sh });
    // the product's own price at its extremes: what earns the money, not the inputs or the currencies
    const prod = (g) => /^(cmd|nor)\./.test(raw(g.ds[0])[0] || '') && g.ds.reduce((t, d) => t + +d.sens, 0) > 0 && g.swing >= G[0].swing * 0.25 && !/alumina/i.test(g.label);
    const ext = (fn) => (d) => { const v = (H[raw(d)[0]] || []).filter((p) => p[0] >= back(today, 365)).map((p) => p[1]); return v.length > 20 || /^nor\./.test(raw(d)[0]) ? fn(...v) : null; };
    const lo = make(ext(Math.min), prod), hi = make(ext(Math.max), prod);
    // a price that is at its extreme today moves nothing: say so instead of leaving it out
    const there = (m) => { const t = G.filter((g) => prod(g) && !m.sh[g.key]).map((g) => esc(g.label)); return t.length && t.length < G.filter(prod).length ? ` (${t.join(', ')} is there already)` : ''; };
    if (Object.keys(lo.sh).length) out.push({ id: 'lo', name: 'The low of the last 12 months', src: say(lo.txt) + there(lo), shifts: lo.sh });
    if (Object.keys(hi.sh).length) out.push({ id: 'hi', name: 'The high of the last 12 months', src: say(hi.txt) + there(hi), shifts: hi.sh });
    return out;
  }
  function scenarioTable(r) {
    const L = SC.list; if (!L || !L.length) return '';
    const base = derived(r, whatIf(r, {}, 0)), price = S.price != null ? S.price : (r.value || {}).price, fy = base.years.slice(-1)[0]; if (!fy) return '';
    const path = onCurve(r) ? groups(r).filter((g) => g.ds[0].curve).slice(0, 2).map((g) => `${esc(g.label.replace(/ \(.*\)$/, ''))} ${fades(r, g)}`).join(', ') : '';
    const rows = [{ id: null, name: (r.meta || {}).template === 'tankers' ? 'Our own path' : path ? 'The futures market’s prices' : 'Today’s prices', src: (r.meta || {}).template === 'tankers' ? 'rates go back toward an average year as fast as they have before' : path ? `${path}, from ${qLab(r.quarters[1].fy, r.quarters[1].period)} to ${qLab(r.quarters.slice(-1)[0].fy, r.quarters.slice(-1)[0].period)}` : 'held flat from here on', D: base }]
      .concat(L.map((s) => Object.assign({}, s, { D: derived(r, whatIf(r, s.shifts, s.extra || 0)) })));
    const E = rows.map((x) => x.D.years.slice(-1)[0].eps_w), con = fin(fy.consensus_eps) ? +fy.consensus_eps : null, all = E.concat(con != null ? [con] : [], [0]), lo = Math.min(...all), hi = Math.max(...all), X = (v) => ((v - lo) / (hi - lo || 1) * 100).toFixed(2);
    const vb0 = valueBand(rows[0].D), tag0 = vb0 ? vb0[1].mid : null;
    return `<div class="md-sc" role="table" aria-label="Scenarios"><div class="md-sc-r hd" role="row"><span>Scenario</span><span>EPS ${fy.fy}${con != null ? ' · white line: the analysts' : ''}</span><span class="n">EPS</span><span class="n">${con != null ? 'vs analysts' : ''}</span><span class="n">Price tag</span><span class="n">against today’s</span></div>${rows.map((x, i) => {
      const e = E[i], vb = valueBand(x.D), v = vb && vb[1].mid, on = x.id === S.sc && (x.id || !active());
      return `<button type="button" class="md-sc-r${on ? ' on' : ''}" role="row" data-sc="${x.id || ''}" aria-pressed="${on}"><span class="nm"><b>${x.name}</b><small>${x.src}</small></span>
        <span class="tr">${con != null ? `<i class="c" style="left:${X(con)}%"></i>` : ''}<i class="b" style="left:${X(Math.min(0, e))}%;width:${(Math.abs(e) / (hi - lo || 1) * 100).toFixed(2)}%"></i><i class="p" style="left:${X(e)}%"></i></span>
        <span class="n">${num(e, 2)}</span><span class="n">${con != null ? pctSpan(vsPct(e, con)) : ''}</span><span class="n">${v != null && v > 0 ? num(v, v < 20 ? 1 : 0) : '—'}</span><span class="n">${i && v != null && v > 0 && tag0 > 0 ? pctSpan(vsPct(v, tag0)) : '—'}</span></button>`; }).join('')}</div>`;
  }
  /* what the past month's prices did to next year's profit, before anyone touches a slider: the engine's own case (assets/watch.js, api.world_cases) */
  async function drawMonth() {
    const el = $('mdMonth'), W = window.Watch; if (!el || !W) return; const c = (await W.all().catch(() => [])).find((x) => x.isin === S.isin && x.kind === 'price'); if (!c || !$('mdMonth')) return; const P = ((c.facts || {}).parts || []).filter((p) => Math.abs(p.eff) >= .1); W.style();
    $('mdMonth').innerHTML = `<div class="rp-sub-h">What the past month did</div><p>${esc(c.seen)} ${esc(c.means || '')} ${esc(c.worth || '')}</p>${W.bars(P.map((p) => ({ label: p.when ? `${p.label} ${p.when}` : p.label, chg: W.chg(p), v: p.eff })), (v) => `${sgn(v, 1)} %`)}`; $('mdMonth').hidden = false;
  }
  async function drawScenarios() {
    const r = row(), el = $('mdSc'); if (!r || !el) return;
    if (SC.variant !== S.variant) { SC.variant = S.variant; SC.list = null; const l = await buildScenarios(r).catch((e) => { console.error('scenarios', e); return []; }); if (SC.variant !== S.variant || row() !== r) return; SC.list = l; }
    const box = $('mdSc'); if (box) { box.innerHTML = scenarioTable(r); box.parentNode.hidden = !box.innerHTML; }
  }

  function whatIfCards(r, G) {
    const fyN = (r.years || []).slice(-1)[0];
    return `<div class="md-wi">${G.slice(0, 3).map((g) => {
      const s = meanOf(shiftOf(g)), one = {}; one[g.key] = g.step;
      const e10 = whatIf(r, one), dFy = fyN ? r.quarters.reduce((t, q, i) => t + (q.fy === fyN.fy ? e10[i].eps : 0), 0) : null;
      return `<div class="md-wi-card"><div class="h"><span>${esc(g.label)}</span><small>${fades(r, g) ? `${fades(r, g)} ${esc(g.unit)}` : `${num(g.latest, g.latest < 20 ? 3 : 0)} ${esc(g.unit)} · ${dLabel(g.last_obs)}`}</small></div>
        <input type="range" min="${-g.range}" max="${g.range}" step="${g.pp ? 25 : 1}" value="${Math.round(s * 100)}" data-g="${esc(g.key)}" aria-label="${esc(g.label)}, change from ${g.ds[0].curve ? 'the futures market’s prices' : 'today’s level'} in ${g.pp ? 'basis points' : 'percent'}">
        <div class="rd"></div>
        <div class="ef">${g.pp ? '+0.25 pp' : '+10 %'} → ${sgn(per10(r, g))} MNOK ${mWord(r)} a quarter${dFy != null ? ` · FY${fyN.fy} EPS ${sgn(dFy, 2)}` : ''} · 1σ a quarter ±${num(g.swing)} MNOK${g.guided ? ` · next quarter guided (${num(g.guided[1], 0)}–${num(g.guided[2], 0)})` : ''}</div></div>`;
    }).join('')}</div>`;
  }
  function driverTable(r, G) {
    const hz = (r.meta && r.meta.horizon) || r.quarters.map((q) => qLab(q.fy, q.period));
    return `<div class="md-tbl-wrap"><table class="rp-tbl md-tbl md-drv"><thead><tr><th>Driver</th><th class="num">${onCurve(r) ? 'Now' : 'From here on'}</th><th>Path by quarter<small> · underline: share of the pricing window already seen</small></th><th class="num">+10 % (a rate +0.25 pp), MNOK/q</th><th class="num">1σ/q</th></tr></thead><tbody>${
      G.map((g) => g.ds.map((d, j) => `<tr><td class="nm">${j ? '<span style="color:var(--text4)">└ </span>' : ''}${esc(short(d.label) + (d.calibrate ? ' + mark-up' : ''))}<small style="display:block">${esc(d.label)} · ${esc((d.series || []).join(', '))}</small></td>` +
        `<td class="num">${num(d.latest, +d.latest < 20 ? 3 : 0)} <small>${esc(d.unit)}</small></td>` +
        `<td><span class="md-path">${hz.map((h) => `<span style="--k:${Math.round(100 * (+(d.known || {})[h] || 0))}%" title="${esc(h)}: ${Math.round(100 * (+(d.known || {})[h] || 0))}% of the window seen">${fin((d.path || {})[h]) ? num((d.path || {})[h], +d.latest < 20 ? 2 : 0) : '—'}</span>`).join('')}</span></td>` +
        `<td class="num">${sgn((+d.sens) * (d.unit === '%' ? 0.25 : (+d.latest) * 0.1))}</td><td class="num">${j ? '' : '±' + num(g.swing)}</td></tr>`).join('')).join('')}</tbody></table></div>
      <div class="rp-note">Columns: ${hz.map(esc).join(' · ')}. Each quarter averages the driver over the window the company prices on (its lag); ${onCurve(r) ? 'days not yet seen carry what the futures market pays for delivery that month; a price without a futures market stays at today’s.' : "days not yet seen carry today's level, so later quarters are today's prices held flat (LME uses the 3-month price)."}</div>`;
  }

  /* ── below EBITDA, net debt, the record ── */
  function belowBlock(r) {
    const b = r.below || {}, kv = (l, v) => `<div class="rp-kv"><span>${l}</span><b>${v}</b></div>`;
    const nd = (r.net_debt || []).map((x) => `<span><small>${qShort(x.fy, x.period)}</small>${bn(x.net_debt)}</span>`).join('');
    const ebit = mWord(r) === 'EBIT', pre = mWord(r) === 'pre-tax profit', pbf = (r.value || {}).pb_fair;
    return (pre || (ebit && !+b.da) ? '' : kv('D&amp;A a quarter', `${num(b.da)} MNOK`)) + (pre ? '' : kv('Financial items a quarter', `${num(b.fin)} MNOK`)) +
      (pbf ? kv('Book value per share', `${num(pbf.bvps, 2)} NOK <small>price/book ${num(pbf.price_pb, 2)}×</small>`) : '') + kv('Tax rate', `${num(100 * b.tax_rate, 1)}%`) +
      kv("Owners' share of net income", `${num(100 * b.ni_share, 1)}%`) + kv('Shares', `${num(b.shares)} m`) + (fin(b.capex) ? kv('Capex a quarter', `${num(b.capex)} MNOK`) : '') +
      kv(`${mWord(r)} → EPS`, `+1,000 MNOK = ${sgn(1000 * (+b.eps_per_mnok || 0), 2)} NOK`) +
      `<div class="rp-note">${esc(b.basis || '')}; last statement ${esc(b.last_q || '—')}. ${fin(b.net_debt) ? `Net debt from ${bn(b.net_debt)}: ${mWord(r)} + financial items − tax${fin(b.capex) ? ' + capex' : ''} − dividends (paid in the month they were paid last year).` : ''}</div>` +
      (nd ? `<div class="rp-drift md-nd">${nd}</div>` : '');
  }
  function recordBlock(r) {
    const mg = S.grade.filter((g) => g.variant === S.variant), ng = S.ngrade.filter((g) => g.variant === S.variant);
    const nx = S.cal[0];
    let s = mg.length ? `<div class="md-tbl-wrap"><table class="rp-tbl"><thead><tr><th>Quarter</th><th>Frozen</th><th class="num">Model</th><th class="num">Consensus</th><th class="num">Actual</th><th>Closer</th></tr></thead><tbody>${mg.map((g) =>
      `<tr><td class="nm">${qLab(g.fiscal_year, g.period)}</td><td>${dLabel(g.frozen_asof)}</td><td class="num">${num(g.model_eps, 2)}</td><td class="num">${num(g.consensus_eps, 2)}</td><td class="num">${num(g.actual_eps, 2)}</td><td>${+g.model_abs_err < +g.consensus_abs_err ? '<span class="rp-u">the model</span>' : +g.model_abs_err > +g.consensus_abs_err ? 'consensus' : 'level'}</td></tr>`).join('')}</tbody></table></div>`
      : `<div class="rp-note" style="margin-top:0">The model's own record starts with ${nx ? `the ${esc(nx.period)} ${nx.fiscal_year} report, ${dLabel(nx.planned_date)}${nx.source === 'estimated' ? ' (estimated date)' : ''}` : 'the next report'}: the last row frozen before it is graded against the result and that day's consensus.</div>`;
    if (ng.length) s += `<div class="rp-h" style="margin-top:12px"><b>The nowcast's live record</b><span>its quarter 1, frozen the day before each report</span></div><div class="md-tbl-wrap"><table class="rp-tbl"><thead><tr><th>Quarter</th><th>Frozen</th><th class="num">Nowcast</th><th class="num">Consensus</th><th class="num">Actual</th><th>Closer</th></tr></thead><tbody>${ng.map((g) =>
      `<tr><td class="nm">${qLab(g.fiscal_year, g.period)}</td><td>${dLabel(g.frozen_asof)}</td><td class="num">${num(g.nowcast_eps, 2)} <small>${num(g.eps_low, 2)}–${num(g.eps_high, 2)}</small></td><td class="num">${num(g.consensus_eps, 2)}</td><td class="num">${num(g.actual_eps, 2)}${g.in_range ? ' <small>in range</small>' : ''}</td><td>${+g.nowcast_abs_err < +g.consensus_abs_err ? '<span class="rp-u">the nowcast</span>' : +g.nowcast_abs_err > +g.consensus_abs_err ? 'consensus' : 'level'}</td></tr>`).join('')}</tbody></table></div>`;
    const h = S.hist.filter((x) => x.variant === S.variant);
    const days = [...new Set(h.map((x) => x.asof_date))];
    s += days.length >= 3 ? histSpark(h) : `<div class="rp-note">Frozen daily since ${dLabel(days[0])}; the day-by-day line appears after three days.</div>`;
    return s;
  }
  function histSpark(h) {
    const pts = h.map((x) => { const y = (x.years || []).slice(-1)[0]; return y ? { d: x.asof_date, m: +y.eps, c: fin(y.consensus_eps) ? +y.consensus_eps : null, fy: y.fy } : null; }).filter(Boolean);
    const W = 560, H = 84, L = 4, R = 86, T = 8, B = 16, t0 = Date.parse(pts[0].d), t1 = Date.parse(pts[pts.length - 1].d);
    const vals = pts.flatMap((p) => [p.m, p.c]).filter(fin), v0 = Math.min(...vals), v1 = Math.max(...vals), sp = (v1 - v0) || 0.1;
    const X = (d) => L + ((Date.parse(d) - t0) / Math.max(1, t1 - t0)) * (W - L - R), Y = (v) => T + (1 - (v - v0 + sp * 0.08) / (sp * 1.16)) * (H - T - B);
    const line = (k, c) => `<polyline fill="none" stroke="${c}" stroke-width="1.8" points="${pts.filter((p) => fin(p[k])).map((p) => `${X(p.d).toFixed(1)},${Y(p[k]).toFixed(1)}`).join(' ')}"/>`;
    const last = pts[pts.length - 1];
    return `<div class="rp-h" style="margin-top:12px"><b>FY${last.fy} EPS, day by day</b><span>the model against consensus</span></div><svg class="rp-ncspark" viewBox="0 0 ${W} ${H}" width="100%">${line('c', 'var(--text1)')}${line('m', 'var(--ice)')}` +
      `<text x="${W - R + 6}" y="${Y(last.m) + 3}" fill="var(--ice)" font-size="9">model ${num(last.m, 2)}</text>${fin(last.c) ? `<text x="${W - R + 6}" y="${Y(last.c) + 3}" fill="var(--text1)" font-size="9">consensus ${num(last.c, 2)}</text>` : ''}</svg>`;
  }

  /* ── assembly: paint() once per variant; update() on every slider move or column pick (the sliders stay put) ── */
  function paint() {
    const r = row(); if (!r) return;
    const G = groups(r), order = ((r.meta || {}).variants || []).map((x) => x[0]);
    const vars = Object.keys(S.rows).filter((k) => k === S.variant || !order.length || order.includes(k)).sort((a, b) => (a === 'guided' ? -1 : b === 'guided' ? 1 : order.indexOf(a) - order.indexOf(b)));
    const lab = (k) => vLabel(r, k), nG = Math.min(3, G.length);
    $('mdBody').innerHTML = `<div class="md-top"><div class="md-lede" id="mdLede"></div>${vars.length > 1 ? `<div class="md-seg" role="group" aria-label="Model variant">${vars.map((k) => `<button data-v="${esc(k)}" class="${k === S.variant ? 'on' : ''}" aria-pressed="${k === S.variant}">${esc(lab(k))}</button>`).join('')}</div>` : ''}</div>
      <div id="mdKpis"></div><div class="md-legend" id="mdLegend"></div><div class="md-chart" id="mdChart"></div>
      <div class="md-cols"><div><div class="rp-sub-h">The years</div><div id="mdYears"></div></div><div><div class="rp-sub-h">Price tags to compare with</div><div id="mdValue"></div></div></div>
      <div id="mdPaths" hidden></div>
      <div class="md-month" id="mdMonth" hidden></div>
      <div class="md-sc-wrap" hidden><div class="rp-sub-h">Scenarios <small style="text-transform:none;letter-spacing:.03em;color:var(--text3)">· each defined by data; click one to put the whole section on it</small></div><div id="mdSc"></div></div>
      <div class="md-wi-res" id="mdWiRes"></div>
      <details class="md-own"><summary>Try your own prices: ${nG === 1 ? `the one that swings ${mWord(r)}` : `the ${nG === 2 ? 'two' : 'three'} that swing ${mWord(r)} most`}</summary>${whatIfCards(r, G)}</details>
      <div class="rp-sub-h">Segments by quarter <small style="text-transform:none;letter-spacing:.03em;color:var(--text4)">· pick a forecast quarter to see what moves it</small></div><div id="mdSeg"></div>
      <div class="rp-sub-h">Every driver</div>${driverTable(r, G)}
      <div class="md-cols"><div><div class="rp-sub-h">Below ${mWord(r)}${(r.net_debt || []).length ? ' · net debt' : ''}</div>${belowBlock(r)}</div><div><div class="rp-sub-h">The record</div>${recordBlock(r)}</div></div>
      <div class="rp-note">How it works: quarter 1 is the nowcast (the company's guidance, its published sensitivities applied to the World page's prices, judgment where nothing prices a segment, each with its basis). Later quarters roll the same bridge ${onCurve(r) ? 'at what the futures market pays for each month' : "with today's prices held flat"}, each segment's usual seasonal change and the next quarter's one-offs reversed; EPS through the company's fitted EBITDA→EPS lines, with an explicit P&amp;L bridge beside it. Value: next twelve months' EPS × the company's own P/E at its quarter-ends over five years (25th–75th percentile) and × its sector's forward P/E. Frozen every day, graded on each report. Model ${esc(r.model_version)}, card ${esc(r.card_version)}, run ${dLabel(r.asof_date)}.</div>`;
    update(); drawPaths(r);
  }
  /* the prices the model stands on: the past year and what the futures market pays ahead (assets/price-path.js) */
  async function drawPaths(r) {
    const el = $('mdPaths'), D = groups(r).map((g) => g.ds[0]).filter((d) => d.curve); if (!el || !D.length || !window.PricePath) return; el.hidden = false; el.innerHTML = `<div class="rp-sub-h">The prices it stands on</div><div></div>${PricePath.KEY()}`;
    const q = r.quarters.slice(-1)[0], n = await PricePath.draw(el.children[1], D.map((d) => ({ sid: d.series[0] })), { until: `${q.fy + 1}-01-31` }); if (row() === r) el.hidden = !n;
  }
  function update() {
    const r = row(); if (!r) return;
    const wi = whatIf(r), D = derived(r, wi), on = active(), price = S.price != null ? S.price : (r.value || {}).price;
    const fyN = D.years.slice(-1)[0], gapN = fyN ? vsPct(fyN.eps_w, fyN.consensus_eps) : null;
    $('mdLede').innerHTML = fyN ? `${on ? 'With the moves below' : onCurve(r) ? 'At what the futures market pays for each month ahead,' : (r.meta || {}).template === 'tankers' ? (S.variant === 'futures' ? 'If today’s rates last,' : 'If rates go back to normal the way they have before,') : "At today's prices"} ${esc(window.INTEL.niceName((r.meta || {}).name || r.ticker, r.ticker))} earns <b>${num(fyN.eps_w, 2)}</b> a share in ${fyN.fy}` +
      `${fin(fyN.consensus_eps) ? `, ${gapN < 0 ? 'below' : 'above'} the analysts' ${num(fyN.consensus_eps, 2)} (${pctSpan(gapN)})` : ''}. ` +
      `${valueBand(D) ? `At ${TAG[valueBand(D)[0]] || 'its peers’ usual P/E'} that would cost ${num(valueBand(D)[1].low, 0)}–${num(valueBand(D)[1].high, 0)} NOK; the share costs ${num(price, 2)}.` : ''}` : '';
    $('mdKpis').innerHTML = kpis(r, D);
    const cs0 = columns(r, wi), any = (f) => cs0.some(f);
    $('mdLegend').innerHTML = (any((c) => c.kind === 'reported') ? `<span><i style="background:${COL.rep}"></i>Reported${any((c) => c.yahoo) ? ' (Yahoo)' : ''}</span>` : '') +
      (any((c) => c.kind === 'nowcast') ? `<span><i style="background:${COL.now}"></i>Nowcast · next report</span>` : '') + `<span><i style="background:${COL.model};opacity:.62"></i>Model</span>` +
      `<span><b class="md-lg-rng"></b>Range</span><span><i class="md-lg-dia"></i>Consensus</span>` +
      (any((c) => c.g && fin(c.g.nowcast_eps)) ? `<span><i style="background:${COL.now};height:2px;vertical-align:3px"></i>Nowcast's call before the report</span>` : '') +
      (on ? `<span><i class="md-lg-wi"></i>What-if</span>` : '');
    $('mdYears').innerHTML = yearStrips(D);
    $('mdValue').innerHTML = valueStrips(r, D);
    $('mdWiRes').innerHTML = on ? `With these moves: ${D.years.map((y) => `FY${y.fy} EPS <b>${num(y.eps_w, 2)}</b> (${sgn(y.d, 2)})`).join(' · ')} · next 12 months ${num(D.ntm, 2)}${valueBand(D) ? ` · price tag ${num(valueBand(D)[1].low, 0)}–${num(valueBand(D)[1].high, 0)}` : ''}${S.extra ? ` · with ${esc((SC.list || []).find((x) => x.id === 'loss')?.src || 'higher losses')}` : ''} <button id="mdReset">reset</button>`
      : "Move a slider: the quarters, the years and the value recompute from the model's own sensitivities.";
    $('mdBody').querySelectorAll('input[data-g]').forEach((el) => {
      const g = groups(r).find((x) => x.key === el.dataset.g), raw = g ? shiftOf(g) : 0, varies = Array.isArray(raw) && Math.max(...raw.slice(1)) - Math.min(...raw.slice(1)) > 0.01, sh = Array.isArray(raw) ? meanOf(raw.slice(1)) : raw, rd = el.parentNode.querySelector('.rd');
      if (+el.value !== Math.round(sh * 100)) el.value = Math.round(sh * 100);
      if (g && rd) rd.innerHTML = g.pp ? `<span>${sh ? sgn(sh, 2) + ' pp' : 'today'}</span><span>${num(g.latest + sh, 2)} %</span>`
        : `<span>${sh ? sgn(sh * 100, 0) + '%' + (varies ? ' on average' : '') : g.ds[0].curve ? 'the futures market’s prices' : fades(r, g) ? 'our own path' : 'today'}</span><span>${varies ? 'its own level each quarter' : fades(r, g) ? (sh ? `${num(levelIn(r, g.ds[0], qLab(r.quarters[1].fy, r.quarters[1].period)) * (1 + sh), 0)} ${esc(g.unit)} next quarter` : '') : `${num(g.latest * (1 + sh), g.latest < 20 ? 3 : 0)} ${esc(g.unit)}`}</span>`;
    });
    $('mdSeg').innerHTML = segTable(r, wi) + bridge(r);
    drawChart();
    drawScenarios(); if ($('mdMonth') && $('mdMonth').hidden) drawMonth();
  }
  function drawChart() {
    const r = row(), box = $('mdChart'); if (!r || !box) return;
    const W = Math.max(280, Math.round(box.clientWidth || 700)), wi = whatIf(r), cols = columns(r, wi, W < 560 ? 4 : 6);
    box.innerHTML = epsChart(cols, W) + '<div class="md-tip" id="mdTip" role="tooltip"></div>';
    const t = $('mdTip');
    box.querySelectorAll('.md-hit').forEach((h) => {
      const show = () => {
        t.innerHTML = tip(cols[+h.dataset.i], r); t.style.opacity = 1;
        const bx = box.getBoundingClientRect(), hx = h.getBoundingClientRect(), tw = t.offsetWidth;
        let x = hx.left - bx.left + hx.width / 2 + 12; if (x + tw > bx.width) x = hx.left - bx.left + hx.width / 2 - tw - 12;
        t.style.left = Math.max(0, x) + 'px'; t.style.top = '10px';
      };
      h.addEventListener('mouseenter', show); h.addEventListener('click', show);
      h.addEventListener('mouseleave', () => { t.style.opacity = 0; });
    });
  }
  function wire() {
    const body = $('mdBody');
    body.addEventListener('click', (e) => {
      const v = e.target.closest('[data-v]'), q = e.target.closest('[data-q]'), sc = e.target.closest('[data-sc]');
      if (sc) { const x = (SC.list || []).find((y) => y.id === sc.dataset.sc); S.sc = x ? x.id : null; S.shifts = x ? Object.assign({}, x.shifts) : {}; S.extra = x && x.extra ? x.extra : 0; update(); const b = body.querySelector(`[data-sc="${sc.dataset.sc}"]`); if (b) b.focus({ preventScroll: true }); }
      else if (v) { S.variant = v.dataset.v; S.shifts = {}; S.extra = 0; S.sc = null; paint(); }
      else if (q) { S.sel = +q.dataset.q; update(); }
      else if (e.target.id === 'mdReset') { S.shifts = {}; S.extra = 0; S.sc = null; update(); }
    });
    let raf = 0;
    body.addEventListener('input', (e) => {
      const g = e.target.dataset && e.target.dataset.g; if (!g) return;
      groups(row()).filter((x) => x.key === g).forEach((x) => x.ds.forEach((d) => delete S.shifts['d:' + d.k]));
      S.shifts[g] = (+e.target.value) / 100; S.sc = null;
      cancelAnimationFrame(raf); raf = requestAnimationFrame(update);
    });
    let w = window.innerWidth, t;
    window.addEventListener('resize', () => { if (window.innerWidth === w) return; w = window.innerWidth; clearTimeout(t); t = setTimeout(drawChart, 150); });
  }

  async function render(isin) {
    const I = encodeURIComponent(isin);
    const [latest, acts, grade, ngrade, cal, hist, lp, yre] = await Promise.all([
      safeGet(`model_latest?isin=eq.${I}`),
      safeGet(`company_actuals?isin=eq.${I}&or=(metric.in.(adj_eps,adj_ebitda,"volume:harvest","realized:ebit_kg"),metric.like.seg:*)&select=fiscal_year,period,metric,value,reported_at&order=fiscal_year.desc,period.desc&limit=400`),
      safeGet(`model_grade?isin=eq.${I}&order=fiscal_year.desc,period.desc`),
      safeGet(`nowcast_grade?isin=eq.${I}&order=fiscal_year.desc,period.desc`),
      safeGet(`report_calendar?isin=eq.${I}&kind=eq.results&reported_at=is.null&order=planned_date.asc&limit=2&select=fiscal_year,period,planned_date,source`),
      safeGet(`model_daily?isin=eq.${I}&select=asof_date,variant,years&order=asof_date.asc&limit=1000`),
      safeGet(`latest_price?isin=eq.${I}&select=price`),
      safeGet(`report_reactions?isin=eq.${I}&eps_actual=not.is.null&select=fiscal_year,period,eps_actual,eps_ccy,published_at&order=fiscal_year.asc,period.asc`),
    ]);
    if (!latest || !latest.length) return null;
    S.isin = isin;
    latest.forEach((r) => { S.rows[r.variant] = r; });
    S.variant = S.rows.guided ? 'guided' : latest[0].variant;
    for (const a of acts || []) {
      const k = qk(a.fiscal_year, a.period);
      if (!S.acts.has(k)) S.acts.set(k, { fy: a.fiscal_year, period: a.period, segs: {}, reported_at: a.reported_at });
      const o = S.acts.get(k);
      if (a.metric.startsWith('seg:')) o.segs[a.metric.slice(4)] = +a.value; else o[a.metric] = +a.value;
    }
    S.grade = grade || []; S.ngrade = ngrade || []; S.cal = cal || []; S.hist = hist || [];
    S.price = lp && lp[0] && fin(lp[0].price) ? +lp[0].price : null;
    // Yahoo's reported EPS is in the report currency: convert it at the model's own rate (meta.eurnok for Mowi,
    // meta.usdnok for the tanker and energy models), so the bars sit on the model's NOK scale
    const m0 = latest[0].meta || {}, rc = m0.reported_currency, fxRaw = rc && rc !== 'NOK' ? m0[rc.toLowerCase() + 'nok'] : null,
      fx = fin(+fxRaw) && +fxRaw > 0 ? +fxRaw : null;
    S.yrep = (yre || []).filter((y) => QN[y.period]).map((y) => {
      const conv = fx && y.eps_ccy === m0.reported_currency;
      return { fy: y.fiscal_year, period: y.period, eps: conv ? +y.eps_actual * fx : +y.eps_actual, raw: +y.eps_actual, ccy: y.eps_ccy, fx: conv ? fx : null, at: y.published_at };
    });
    S.sel = 0;
    $('secModel').style.display = '';
    const r = row();
    $('mdMeta').textContent = `${(r.meta && r.meta.horizon || []).slice(-1)[0] ? 'to ' + r.meta.horizon.slice(-1)[0] + ' · ' : ''}drivers → segments → profit per share · run ${dLabel(r.asof_date)}`;
    const jump = $('jump'), after = jump && jump.querySelector('a[href="#secReport"]');
    if (jump && !jump.querySelector('a[href="#secModel"]')) (after ? after.insertAdjacentHTML('afterend', '<a href="#secModel">Model</a>') : jump.insertAdjacentHTML('afterbegin', '<a href="#secModel">Model</a>'));
    wire();
    paint();
    return latest;
  }
  window.DossierModel = { render };
})();
