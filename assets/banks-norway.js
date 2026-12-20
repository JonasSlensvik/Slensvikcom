/* Banks · Norway in depth (2026-10-28 →; its own file since the page was rebuilt around the Nordic scope on 2026-12-02).
   The views built on Norwegian sources, which banks.html shows under "Norway in depth" and folds away when another country
   is chosen: the credit-stress ladder and three decades of rungs, sector stress, what the listed banks lend to (the
   exposure map), what they charge (Finansportalen), what Finanstilsynet found, and the households.
   It also hands the rest of the page what only exists for Norway's 30 listed banks (window.BankNorway): Finanstilsynet's
   reports and our next-quarter EPS against consensus for the league, and the margins the banks publish, the products they
   post and the supervision reports for the bank drawer.
   Data: rpc/world_history (cr.no.* = World Intel source `credit`, cr.no.brreg_* = source `brreg`), api.world_board, api.bank_metrics,
   cr.no.frn_* = source `firds`, api.bank_sector_loans, api.bank_supervision, api.bank_pricing, api.bank_pricing_events, api.nowcast_latest,
   api.instruments, api.bank_rate_notices (the banks' own rate notices, T-35) and api.bank_npl_sale (bad-loan sales, T-51). Runbook: ../ENEXT/docs/banks.md. The sector list mirrors ENEXT research/banks/sectors.py and NOT_HEAD
   mirrors research/banks/pricing.py's NOT_HEADLINE: keep them in step. */
(() => {
  const $ = (s, r = document) => r.querySelector(s);
  const esc = BK.esc;
  const get = BK.get;
  const CREDIT = ['cr.no.gjr_total', 'cr.no.gjr_interest', 'cr.no.gjr_card_revolving', 'cr.no.gjr_consumer_loans', 'cr.no.liens',
    'cr.no.forced_req_movables', 'cr.no.forced_req_realestate', 'cr.no.forced_dwellings', 'cr.no.forced_coop', 'cr.no.forced_commercial',
    'cr.no.bankrupt', 'cr.no.bankrupt_primary', 'cr.no.bankrupt_manufacturing', 'cr.no.bankrupt_construction', 'cr.no.bankrupt_trade',
    'cr.no.bankrupt_transport', 'cr.no.bankrupt_hospitality', 'cr.no.bankrupt_ict', 'cr.no.bankrupt_realestate', 'cr.no.bankrupt_professional',
    'cr.no.unemployment', 'cr.no.house_prices', 'cr.no.hh_mortgages', 'cr.no.hh_cards', 'cr.no.hh_unsecured', 'cr.no.rate_new_mortgage',
    'cr.no.rate_new_other',
    // inside the banks (T-28): savings banks' IFRS 9 allowances by stage over their loans, and the lending survey's loss factors
    'cr.no.ecl_savings_s2', 'cr.no.ecl_savings_s3', 'cr.no.loans_savings',
    'cr.no.nbls_corp_f_losses', 'cr.no.nbls_corp_f_losses_next', 'cr.no.nbls_hh_f_losses', 'cr.no.nbls_hh_f_losses_next'];
  // Brreg's register (World Intel source `brreg`, ENEXT T-59): the fast bankruptcy rung and the home counties
  const BR = 'cr.no.brreg_konkurs', BR_MTD = 'cr.no.brreg_konkurs_mtd', BR_YOY = 'cr.no.brreg_konkurs_mtd_yoy';
  const HOME = {      // county line → the listed banks that lend there (mirrors ENEXT worldintel/registry.py BRREG_COUNTIES)
    trondelag: ['Trøndelag', ['MING', 'MELG', 'GRONG', 'NISB', 'TRSB']], nordnorge: ['Nordland, Troms and Finnmark', ['NONG', 'HELG']],
    innlandet: ['Innlandet', ['SPOL']], vestland: ['Vestland', ['SBNOR', 'SOGN', 'VVL']],
    rogaland: ['Rogaland', ['SB1NO', 'ROGS', 'JAREN', 'HGSB']], agder: ['Agder', ['SBNOR', 'SB1NO']] };
  const BRREG = [BR, BR_MTD, BR_YOY, ...Object.keys(HOME).map((c) => 'cr.no.brreg_konkurs_30d_' + c)];
  const homeOf = (t) => Object.keys(HOME).filter((c) => HOME[c][1].includes(t));
  // bank funding gauge (World Intel source `firds`, ENEXT T-58): NOK bank FRN spreads at issue from ESMA FIRDS
  const FUND = ['cr.no.frn_senior_new', 'cr.no.frn_covered_new', 'cr.no.frn_senior_n', 'cr.no.frn_covered_n'];
  const MARKET = ['pol.no', 'nor.salmon', 'cmd.brent', 'pwr.no2', 'sh.bdry'];
  const BANKS = ['DNB', 'SB1NO', 'MING', 'NONG', 'SPOL', 'SBNOR', 'MORG', 'HELG', 'SOAG', 'RING', 'SPOG', 'PARB', 'INSTA', 'KRAB',
                 'JAREN', 'SKUE', 'MELG', 'AURG', 'BIEN', 'GRONG', 'NISB', 'SNOR', 'ROGS', 'SOGN', 'TINDE', 'TRSB', 'VVL', 'HSPG', 'HGSB', 'AASB'];
  const NAMES = { DNB: 'DNB', SB1NO: 'SpareBank 1 Sør-Norge', MING: 'SpareBank 1 SMN', NONG: 'SpareBank 1 Nord-Norge',
    SPOL: 'SpareBank 1 Østlandet', SBNOR: 'Sparebanken Norge', MORG: 'Sparebanken Møre', HELG: 'SpareBank 1 Helgeland',
    SOAG: 'SpareBank 1 Østfold Akershus', RING: 'SpareBank 1 Ringerike Hadeland', SPOG: 'Sparebanken Øst', PARB: 'Pareto Bank',
    INSTA: 'Instabank', KRAB: 'Kraft Bank', JAREN: 'Jæren Sparebank', SKUE: 'Skue Sparebank', MELG: 'Melhus Sparebank',
    AURG: 'Aurskog Sparebank', BIEN: 'Bien Sparebank', GRONG: 'Grong Sparebank', NISB: 'Nidaros Sparebank',
    SNOR: 'SpareBank 1 Nordmøre', ROGS: 'Rogaland Sparebank', SOGN: 'Sogn Sparebank', TINDE: 'Tinde Sparebank',
    TRSB: 'Trøndelag Sparebank', VVL: 'Voss Veksel- og Landmandsbank', HSPG: 'Høland og Setskog Sparebank',
    HGSB: 'Haugesund Sparebank', AASB: 'Aasen Sparebank',
    NDA: 'Nordea (group)', NDAEK: 'Nordea Eiendomskreditt', SCB: 'Santander Consumer Bank' };   // the last three: capital section only
  const EPISODES = [['2008-09', '2009-12', 'Financial crisis'], ['2014-10', '2016-12', 'Oil downturn'],
                    ['2020-03', '2021-06', 'Pandemic'], ['2021-09', '2023-12', 'Rate hikes']];

  // sector list: research/banks/sectors.py (names, signals); counts are bankruptcies, prices invert
  const SECTORS = [
    ['households', 'Households', 'cr.no.liens'], ['cre', 'Commercial real estate', 'cr.no.bankrupt_realestate'],
    ['residential_dev', 'Residential development', 'cr.no.bankrupt_construction'], ['construction', 'Building and construction', 'cr.no.bankrupt_construction'],
    ['seafood', 'Fishing and aquaculture', 'nor.salmon'], ['agriculture', 'Agriculture and forestry', 'cr.no.bankrupt_primary'],
    ['shipping', 'Shipping', 'sh.bdry'], ['oil_offshore', 'Oil, gas and offshore', 'cmd.brent'], ['power', 'Power and renewables', 'pwr.no2'],
    ['manufacturing', 'Manufacturing', 'cr.no.bankrupt_manufacturing'], ['trade_hospitality', 'Trade, hotels, restaurants', 'cr.no.bankrupt_trade'],
    ['tmt', 'Technology, media, telecom', 'cr.no.bankrupt_ict'], ['services', 'Business and other services', 'cr.no.bankrupt_professional'],
    ['transport', 'Transport (excl. shipping)', 'cr.no.bankrupt_transport'], ['finance', 'Financial and insurance', null],
    ['healthcare', 'Healthcare', null], ['public', 'Public sector', null], ['corporate', 'Corporate, not split', 'cr.no.bankrupt'],
    ['other', 'Other corporate', 'cr.no.bankrupt'],
  ];
  const PRICES = new Set(['nor.salmon', 'cmd.brent', 'sh.bwet', 'sh.bdry', 'pwr.no1', 'pwr.no2', 'pwr.no3', 'pwr.no4', 'pwr.no5']);

  // ── series transforms ───────────────────────────────────────────────────
  const S = {};            // id → [{k:'YYYY-MM', t: ms, v}]
  const META = {};
  const ymShift = (k, n) => { const [y, m] = k.split('-').map(Number); const i = y * 12 + m - 1 + n; return `${Math.floor(i / 12)}-${String(i % 12 + 1).padStart(2, '0')}`; };
  const kToT = (k) => Date.UTC(+k.slice(0, 4), +k.slice(5, 7) - 1, 15);
  const mean = (a) => a.reduce((s, x) => s + x, 0) / a.length;
  function monthly(id) {            // month buckets (mean within a month) — daily/weekly prices, monthly/quarterly series
    const m = new Map();
    for (const o of S[id] || []) { const a = m.get(o.k) || [0, 0]; a[0] += o.v; a[1]++; m.set(o.k, a); }
    return new Map([...m].sort((a, b) => a[0] < b[0] ? -1 : 1).map(([k, [s, n]]) => [k, s / n]));
  }
  function yoy12(id) {              // counts: y/y change of the 12-month total (monthly → 12 obs, quarterly → 4)
    const m = monthly(id); const freq = (META[id] || {}).frequency === 'Q' ? 4 : 12;
    const tot = new Map();
    for (const k of m.keys()) {
      let s = 0, n = 0; for (let i = 0; i < 12; i++) { const v = m.get(ymShift(k, -i)); if (v != null) { s += v; n++; } }
      if (n === freq) tot.set(k, s);
    }
    const out = [];
    for (const [k, s] of tot) { const p = tot.get(ymShift(k, -12)); if (p) out.push({ k, t: kToT(k), v: (s / p - 1) * 100, tot: s }); }
    return out;
  }
  function total12(id) { const r = yoy12(id); return r.length ? r[r.length - 1].tot : null; }
  function yoyLevel(id) {           // balances and prices: 3-month average vs a year earlier
    const m = monthly(id); const out = [];
    for (const k of m.keys()) {
      const now = [0, -1, -2].map((i) => m.get(ymShift(k, i))).filter((v) => v != null);
      const then = [0, -1, -2].map((i) => m.get(ymShift(k, i - 12))).filter((v) => v != null);
      if (now.length && then.length && mean(then) > 0) out.push({ k, t: kToT(k), v: (mean(now) / mean(then) - 1) * 100 });
    }
    return out;
  }
  function yoyStock(id) {           // stocks (credit): value vs 12 months earlier
    const m = monthly(id); const out = [];
    for (const [k, v] of m) { const p = m.get(ymShift(k, -12)); if (p) out.push({ k, t: kToT(k), v: (v / p - 1) * 100 }); }
    return out;
  }
  function levels(id) { return [...monthly(id)].map(([k, v]) => ({ k, t: kToT(k), v })); }
  const last = (a) => a && a.length ? a[a.length - 1] : null;
  const isPrice = (id) => PRICES.has(id) || /house_prices/.test(id);
  function reading(id) {            // the sector/rung reading used for stress colour
    if (!id) return null;
    const r = id.startsWith('cr.no.bankrupt') || id === 'cr.no.liens' || id.startsWith('cr.no.forced') ? last(yoy12(id)) : last(yoyLevel(id));
    return r ? { ...r, invert: isPrice(id) } : null;
  }
  function stress(v, invert) {
    if (v == null || isNaN(v)) return 'na';
    const x = invert ? -v : v;
    return x >= 15 ? 'hot' : x >= 5 ? 'warm' : x <= -10 ? 'cool' : 'flat';
  }
  const CLR = { hot: 'var(--hot)', warm: 'var(--warm)', flat: 'var(--flat)', cool: 'var(--cool)', na: 'var(--text4)' };
  const sgn = (v, dp = 0) => v == null || isNaN(v) ? '—' : (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(dp) + '%';
  const fmtN = (v, dp = 0) => v == null || isNaN(v) ? '—' : (+v).toLocaleString('nb-NO', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const monthName = (k) => k ? new Date(kToT(k)).toLocaleString('en-GB', { month: 'short', year: 'numeric', timeZone: 'UTC' }) : '—';

  // ── tiny SVG charts ─────────────────────────────────────────────────────
  function spark(pts, color, { zero = false, h = 34 } = {}) {
    if (!pts || pts.length < 2) return '<svg></svg>';
    const W = 200, H = h, vs = pts.map((p) => p.v);
    let lo = Math.min(...vs), hi = Math.max(...vs); if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    const x = (i) => (i / (pts.length - 1)) * W, y = (v) => H - 3 - ((v - lo) / (hi - lo)) * (H - 6);
    const d = pts.map((p, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(p.v).toFixed(1)}`).join('');
    const z = zero && lo < 0 && hi > 0 ? `<line x1="0" x2="${W}" y1="${y(0).toFixed(1)}" y2="${y(0).toFixed(1)}" stroke="rgba(255,255,255,.14)" stroke-dasharray="2 3"/>` : '';
    return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">${z}<path d="${d}" fill="none" stroke="${color}" stroke-width="1.4" vector-effect="non-scaling-stroke"/>` +
      `<circle cx="${x(pts.length - 1).toFixed(1)}" cy="${y(vs[vs.length - 1]).toFixed(1)}" r="2.2" fill="${color}"/></svg>`;
  }

  function lineChart(el, lines, { yFmt = (v) => v.toFixed(0), clamp = null, zero = true, bands = false, unit = '' } = {}) {
    lines = lines.filter((l) => l.pts && l.pts.length > 1);
    if (!el) return;
    if (!lines.length) { el.innerHTML = '<div class="empty">No data</div>'; return; }
    const W = el.clientWidth || 700, H = el.clientHeight || 220, L = 40, R = 10, T = 8, B = 22;
    const cl = (v) => clamp ? Math.max(-clamp, Math.min(clamp, v)) : v;
    const ts = lines.flatMap((l) => l.pts.map((p) => p.t)), vs = lines.flatMap((l) => l.pts.map((p) => cl(p.v)));
    const t0 = Math.min(...ts), t1 = Math.max(...ts);
    let lo = Math.min(...vs), hi = Math.max(...vs); if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    const pad = (hi - lo) * 0.06 || 1; lo -= pad; hi += pad;
    const x = (t) => L + ((t - t0) / (t1 - t0 || 1)) * (W - L - R), y = (v) => T + (1 - (cl(v) - lo) / (hi - lo)) * (H - T - B);
    const step = niceStep((hi - lo) / 5); const ticks = []; for (let v = Math.ceil(lo / step) * step; v <= hi; v += step) ticks.push(v);
    const yrs = []; const y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear();
    const every = Math.max(1, Math.ceil((y1 - y0 + 1) / Math.max(2, Math.floor((W - L) / 70))));
    for (let yr = y0; yr <= y1 + 1; yr++) { const t = Date.UTC(yr, 0, 1); if (t >= t0 && t <= t1 && (yr - y0) % every === 0) yrs.push([yr, t]); }
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">`;
    if (bands) for (const [ei, [a, b, name]] of EPISODES.entries()) {
      const ta = kToT(a), tb = kToT(b); if (tb < t0 || ta > t1) continue;
      const xa = x(Math.max(ta, t0)), xb = x(Math.min(tb, t1));
      s += `<rect x="${xa}" y="${T}" width="${Math.max(1, xb - xa)}" height="${H - T - B}" fill="rgba(245,166,35,0.055)"/>` +
           `<text x="${xa + 3}" y="${T + 9 + (ei % 2) * 11}" fill="rgba(245,166,35,0.5)" font-size="8.5" letter-spacing=".08em">${esc(name.toUpperCase())}</text>`;
    }
    for (const v of ticks) s += `<line x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}" stroke="${Math.abs(v) < 1e-9 && zero ? 'rgba(255,255,255,.2)' : 'var(--grid)'}"/>` +
      `<text x="${L - 6}" y="${y(v) + 3}" text-anchor="end" fill="var(--text4)" font-size="9">${esc(yFmt(v))}</text>`;
    for (const [yr, t] of yrs) s += `<text x="${x(t)}" y="${H - 6}" text-anchor="middle" fill="var(--text4)" font-size="9">${yr}</text>`;
    for (const l of lines) {
      const d = l.pts.map((p, i) => `${i ? 'L' : 'M'}${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join('');
      s += `<path d="${d}" fill="none" stroke="${l.color}" stroke-width="${l.w || 1.5}" ${l.dash ? `stroke-dasharray="${l.dash}"` : ''} stroke-linejoin="round"/>`;
    }
    s += `<line class="xh" x1="0" x2="0" y1="${T}" y2="${H - B}" stroke="rgba(255,255,255,.25)" visibility="hidden"/></svg><div class="tt"></div>`;
    el.innerHTML = s;
    const svg = el.querySelector('svg'), tt = el.querySelector('.tt'), xh = el.querySelector('.xh');
    el.onmousemove = (e) => {
      const r = svg.getBoundingClientRect(); const px = (e.clientX - r.left) * (W / r.width);
      const t = t0 + ((px - L) / (W - L - R)) * (t1 - t0);
      const rows = lines.map((l) => { let best = null; for (const p of l.pts) if (!best || Math.abs(p.t - t) < Math.abs(best.t - t)) best = p; return [l, best]; })
        .filter(([, p]) => p && Math.abs(p.t - t) < 1000 * 86400 * 70);
      if (!rows.length) { tt.style.display = 'none'; xh.setAttribute('visibility', 'hidden'); return; }
      const tx = x(rows[0][1].t); xh.setAttribute('x1', tx); xh.setAttribute('x2', tx); xh.setAttribute('visibility', 'visible');
      tt.innerHTML = `<b>${monthName(rows[0][1].k)}</b><br>` + rows.map(([l, p]) => `<i style="background:${l.color}"></i>${esc(l.name)} <b>${esc(yFmt(p.v))}${unit}</b>`).join('<br>');
      tt.style.display = 'block';
      const left = (tx / W) * r.width; tt.style.left = Math.min(r.width - tt.offsetWidth - 4, Math.max(0, left + 12)) + 'px'; tt.style.top = '6px';
    };
    el.onmouseleave = () => { tt.style.display = 'none'; xh.setAttribute('visibility', 'hidden'); };
  }
  function niceStep(raw) { const p = Math.pow(10, Math.floor(Math.log10(raw || 1))); const f = raw / p; return (f < 1.5 ? 1 : f < 3.5 ? 2 : f < 7.5 ? 5 : 10) * p; }
  const legend = (el, lines) => { if (el) el.innerHTML = lines.map((l) => `<span><i style="background:${l.color}"></i>${esc(l.name)}</span>`).join(''); };

  // ── the ladder ──────────────────────────────────────────────────────────
  const RUNGS = [
    { id: 'cr.no.gjr_interest', name: 'Unsecured debt', sub: 'interest-bearing balances · Gjeldsregisteret', kind: 'level',
      lag: 'Pressure gauge: balances that are revolving or past due. <b>Since 2022</b> — too short to time.' },
    { id: 'cr.no.liens', name: 'Liens for unpaid debt', sub: 'tinglyste utlegg · SSB 07218', kind: 'count',
      lag: 'Rates → peak <b>29 months</b> later. Business bankruptcies lead it by <b>~6 months</b> (r 0.62).' },
    { id: 'cr.no.forced_req_movables', name: 'Car loans', sub: 'forced-sale requests, chattel · ended Jan 2022', kind: 'count', ended: true,
      lag: 'Liens lead by <b>~10 months</b> (r 0.57); rates by <b>41</b> — the cleanest link. Needs a live successor.' },
    { id: 'cr.no.forced_dwellings', name: 'Mortgages', sub: 'completed forced home sales · SSB 08948', kind: 'count',
      lag: 'Liens lead by <b>~11 months</b> (r 0.33); rates by <b>41</b>. The 2022–23 hikes land around now.' },
    { id: 'cr.no.bankrupt', name: 'Business bankruptcies', sub: 'all enterprises · SSB 07218', kind: 'count',
      lag: 'Rates → peak <b>18 months</b> later: the fastest rung, and it pulls households after it.' },
    { id: 'cr.no.ecl_savings_s3', name: 'Inside the banks', sub: 'savings banks\' stage 3 per loan · SSB 07880', kind: 'book' },
  ];
  const LINKS = ['→ defaults start', '~10 months', 'about the same time', 'parallel rung · leads household liens by ~6 months',
                 'onto the banks\' books · monthly, before the quarter\'s reports'];
  // the banks' own books: an allowance over savings banks' loans, bp, 3-month average (bank loans swing with DNB's repos,
  // so the savings banks, not all banks: ENEXT docs/banks.md → Inside the banks)
  function perLoan(id) {
    const a = monthly(id), l = monthly('cr.no.loans_savings'), r = new Map(), out = [];
    for (const [k, v] of a) { const d = l.get(k); if (d > 0) r.set(k, 1e4 * v / d); }
    for (const k of r.keys()) {
      const xs = [0, -1, -2].map((i) => r.get(ymShift(k, i))).filter((v) => v != null);
      if (xs.length === 3) out.push({ k, t: kToT(k), v: mean(xs) });
    }
    return out;
  }
  function yoyOf(series) {         // y/y change of a level series, keeping the level as .bp
    const m = new Map(series.map((p) => [p.k, p.v]));
    return series.filter((p) => m.get(ymShift(p.k, -12)) > 0).map((p) => ({ ...p, bp: p.v, v: (p.v / m.get(ymShift(p.k, -12)) - 1) * 100 }));
  }
  const qName = (k) => k ? `${k.slice(0, 4)}Q${Math.ceil(+k.slice(5, 7) / 3)}` : '—';
  const net = (v) => v == null || isNaN(v) ? '—' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(v % 1 ? 2 : 0);
  function bookText() {            // stage 2 beside it, the lending survey's loss factors under it
    const s2 = yoyOf(perLoan('cr.no.ecl_savings_s2')), s2n = last(s2);
    const f = (id) => last(levels(id));
    const cl = f('cr.no.nbls_corp_f_losses'), cn = f('cr.no.nbls_corp_f_losses_next');
    const hl = f('cr.no.nbls_hh_f_losses'), hn = f('cr.no.nbls_hh_f_losses_next');
    const lo = levels('cr.no.nbls_corp_f_losses').reduce((m, p) => !m || p.v < m.v ? p : m, null);
    const st = (r) => !r || !r.v ? 'muted' : r.v < 0 ? 'warm' : 'cool';   // ~20–30 banks answer: a regime flag, so only its sign
    return (s2n ? `Allowances over loans, 3-month average. Stage 2: <b>${s2n.bp.toFixed(1)} bp</b>, <span class="${stress(s2n.v, false)}">${sgn(s2n.v)}</span> y/y.<br>` : '') +
      (cl || hl ? `Lending survey ${esc(qName((cl || hl).k))}, losses as a reason to tighten: companies <b class="${st(cl)}">${net(cl && cl.v)}</b>` +
        `${cn ? ` (next <b class="${st(cn)}">${net(cn.v)}</b>)` : ''}, households <b class="${st(hl)}">${net(hl && hl.v)}</b>` +
        `${hn ? ` (next <b class="${st(hn)}">${net(hn.v)}</b>)` : ''}, below 0 = tightened` +
        (lo && lo.v < 0 ? `; the most since ${esc(levels('cr.no.nbls_corp_f_losses')[0].k.slice(0, 4))}: ${net(lo.v)} (companies, ${esc(qName(lo.k))})` : '') +
        '. Lead on reported losses not yet tested.' : '');
  }

  // the fast rung: the register's count beside SSB's, 8–11 days ahead of it (12-month totals need two years; this has 15 months)
  const dayName = (t) => new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  function fastRung() {
    const yo = last(S[BR_YOY]), mtd = last(S[BR_MTD]), mon = levels(BR), m = last(mon);
    if (!yo && !m) return '';
    const st = yo && new Date(yo.t).getUTCDate() >= 10 ? stress(yo.v, false) : 'flat';    // the first days of a month are noise
    const ago = m && monthly(BR).get(ymShift(m.k, -12)), ssb = m && monthly('cr.no.bankrupt').get(m.k);
    const base = yo && mtd ? Math.round(mtd.v / (1 + yo.v / 100)) : null;
    return `<div class="rung fast"><div class="bar" style="--rc:${CLR[st]}"></div>
      <div><div class="nm">↳ Bankruptcies, live</div><div class="sb">firms excl. sole proprietors · Brreg register, daily</div></div>
      <div class="rd num ${st}">${yo ? sgn(yo.v) : '—'}<small>${yo ? 'month to date y/y · to ' + esc(dayName(yo.t)) : 'no month-to-date reading'}</small></div>
      <div class="sp">${spark(mon, CLR[st])}</div>
      <div class="lg">${mtd && base != null ? `<b>${fmtN(mtd.v)}</b> this month against ${fmtN(base)} on the same days a year ago. ` : ''}` +
      (m ? `${esc(monthName(m.k))}: <b>${fmtN(m.v)}</b>${ago ? ` (${sgn((m.v / ago - 1) * 100)} y/y)` : ''}${ssb != null ? `, SSB ${fmtN(ssb)}` : ` — SSB's figure is not out yet`}. ` : '') +
      `The register has a month <b>8–11 days</b> before SSB. The last 1–3 days are provisional; history from Sep 2025.</div></div>`;
  }

  function renderLadder() {
    const box = $('#ladderBox'); const pol = monthly('pol.no'); const polNow = last([...pol.values()]);
    const polK = last([...pol.keys()]); const polYago = pol.get(ymShift(polK || '2026-01', -12));
    let html = `<div class="rung trigger"><div class="bar" style="--rc:var(--amber)"></div>
      <div><div class="nm">Policy rate · the trigger</div><div class="sb">Norges Bank${polYago != null ? ` · ${polYago.toFixed(2)} % a year ago` : ''}</div></div>
      <div class="rd num">${polNow != null ? polNow.toFixed(2) + '<small>%</small>' : '—'}</div>
      <div class="sp">${spark(levels('pol.no').slice(-60), 'var(--amber)')}</div>
      <div class="lg">Rate rises reach the rungs below <b>18–41 months</b> later; cuts take as long to help.</div></div>`;
    const states = [];
    RUNGS.forEach((g, i) => {
      const book = g.kind === 'book';
      const series = book ? yoyOf(perLoan(g.id)) : g.kind === 'level' ? yoyLevel(g.id) : yoy12(g.id);
      const now = last(series); const st = g.ended ? 'na' : stress(now && now.v, false);
      if (!g.ended && now) states.push([g, now, st]);
      const sp = book ? spark(perLoan(g.id).slice(-60), CLR[st]) : spark(series.slice(g.kind === 'level' ? 0 : -72), g.ended ? 'var(--text4)' : CLR[st], { zero: true });
      const rd = book ? `${now ? now.bp.toFixed(1) : '—'}<small>bp · ${now ? sgn(now.v) : '—'} y/y · ${monthName(now && now.k)}</small>`
        : `${now ? sgn(now.v) : '—'}<small>${g.ended ? 'last ' + monthName(now && now.k) : (g.kind === 'level' ? '3m avg y/y · ' : '12m total y/y · ') + monthName(now && now.k)}</small>`;
      html += `<div class="rung${g.ended ? ' ended' : ''}"><div class="bar" style="--rc:${CLR[st]}"></div>
        <div><div class="nm">${esc(g.name)}</div><div class="sb">${esc(g.sub)}</div></div>
        <div class="rd num ${g.ended ? 'faint' : st}">${rd}</div>
        <div class="sp">${sp}</div><div class="lg">${book ? bookText() : g.lag}</div></div>`;
      if (g.id === 'cr.no.bankrupt') html += fastRung();
      if (i < RUNGS.length - 1) html += `<div class="link">${esc(LINKS[i])}</div>`;
    });
    box.innerHTML = html;
    // verdict: count the live rungs heating up; the mortgage rung is what banks provision against
    const hot = states.filter(([, , s]) => s === 'hot' || s === 'warm'), cool = states.filter(([, , s]) => s === 'cool');
    const names = (a) => a.map(([g, n]) => `${g.name.toLowerCase()} ${sgn(n.v)}`).join(', ');
    const v = $('#verdict');
    const label = hot.length >= 3 ? 'Stress is spreading down the ladder' : hot.length ? 'Pockets of stress, not a wave' : cool.length >= 2 ? 'Easing' : 'Quiet';
    v.querySelector('.val').textContent = label;
    v.querySelector('.why').innerHTML = (hot.length ? `Rising: ${esc(names(hot))}. ` : '') + (cool.length ? `Falling: ${esc(names(cool))}. ` : '') +
      'Readings are 12-month totals against the year before, so one bad month does not move them.';
    const un = last(levels('cr.no.unemployment')); const unY = un && monthly('cr.no.unemployment').get(ymShift(un.k, -12));
    const hp = last(yoyLevel('cr.no.house_prices'));
    $('#heroChips').innerHTML = [
      un ? `<span class="chip">Unemployment <b>${un.v.toFixed(1)} %</b>${unY != null ? ` (${(un.v - unY >= 0 ? '+' : '−') + Math.abs(un.v - unY).toFixed(1)} pp y/y)` : ''}</span>` : '',
      hp ? `<span class="chip">House prices <b>${sgn(hp.v, 1)}</b> y/y</span>` : '',
      polNow != null ? `<span class="chip">Policy rate <b>${polNow.toFixed(2)} %</b></span>` : '',
    ].join('');
  }

  // ── history ─────────────────────────────────────────────────────────────
  function renderHistory() {
    const lines = [
      { name: 'Business bankruptcies', color: 'var(--s3)', pts: yoy12('cr.no.bankrupt') },
      { name: 'Liens', color: 'var(--s1)', pts: yoy12('cr.no.liens') },
      { name: 'Car forced-sale requests (to 2022)', color: 'var(--s2)', pts: yoy12('cr.no.forced_req_movables'), dash: '3 3' },
      { name: 'Forced home sales', color: '#e8eef7', pts: yoy12('cr.no.forced_dwellings'), w: 1.8 },
    ];
    lineChart($('#histChart'), lines, { clamp: 80, bands: true, yFmt: (v) => (v > 0 ? '+' : '') + v.toFixed(0), unit: '%' });
    legend($('#histLegend'), lines);
    const LL = [['Rate change', 'Business bankruptcies', 18, 0.41], ['Rate change', 'Liens', 29, 0.38], ['Rate change', 'Car forced sales', 41, 0.55],
                ['Rate change', 'Forced home sales', 41, 0.29], ['Business bankruptcies', 'Liens', 6, 0.62], ['Liens', 'Car forced sales', 10, 0.57],
                ['Liens', 'Forced home sales', 11, 0.33], ['Car forced sales', 'Forced home sales', 0, 0.45]];
    $('#leadLag').innerHTML = '<tr><th>Leader</th><th>Follower</th><th class="r">Lag</th><th>r</th></tr>' +
      LL.map(([a, b, m, r]) => `<tr><td>${esc(a)}</td><td>${esc(b)}</td><td class="r num">${m} mo</td><td class="num"><span class="corr" style="width:${Math.round(r * 60)}px"></span>${r.toFixed(2)}</td></tr>`).join('');
  }

  // ── sectors ─────────────────────────────────────────────────────────────
  function tile(label, sub, id, kind) {
    const series = kind === 'count' ? yoy12(id) : yoyLevel(id); const now = last(series);
    const inv = kind !== 'count'; const st = stress(now && now.v, inv);
    const lvl = kind === 'count' ? total12(id) : last(levels(id));
    const unit = (META[id] || {}).unit || '';
    const lv = kind === 'count' ? `${fmtN(lvl)} in 12 months` : lvl ? `${fmtN(lvl.v, lvl.v < 10 ? 2 : 1)} ${unit}` : '';
    const pts = kind === 'count' ? yoy12(id).slice(-60) : levels(id).slice(-40);
    return `<div class="tile" style="--rc:${CLR[st]}"><div class="tl"><span>${esc(label)}</span><small>${esc(sub)}</small></div>
      <div class="tv num ${st}">${now ? sgn(now.v) : '—'}</div><div class="ts">${esc(lv)} · ${monthName(now && now.k)}</div>
      ${spark(pts, CLR[st], { zero: kind === 'count' })}</div>`;
  }
  function renderSectors() {
    const bk = [['All enterprises', 'cr.no.bankrupt'], ['Construction', 'cr.no.bankrupt_construction'], ['Real estate', 'cr.no.bankrupt_realestate'],
                ['Trade', 'cr.no.bankrupt_trade'], ['Hotels, restaurants', 'cr.no.bankrupt_hospitality'], ['Transport', 'cr.no.bankrupt_transport'],
                ['Manufacturing', 'cr.no.bankrupt_manufacturing'], ['Primary (agri, fish)', 'cr.no.bankrupt_primary'], ['ICT', 'cr.no.bankrupt_ict'],
                ['Professional services', 'cr.no.bankrupt_professional'], ['Forced sales, commercial', 'cr.no.forced_commercial']];
    $('#tilesBk').innerHTML = bk.map(([l, id]) => tile(l, 'y/y', id, 'count')).join('');
    const px = [['Salmon', 'NOK/kg · seafood', 'nor.salmon'], ['Brent', 'USD · oil & offshore', 'cmd.brent'], ['Power NO2', 'NOK/kWh · producers', 'pwr.no2'],
                ['Dry-bulk freight', 'BDRY · shipping', 'sh.bdry'], ['House prices', 'index · collateral', 'cr.no.house_prices']];
    $('#tilesPx').innerHTML = px.map(([l, s, id]) => tile(l, s, id, 'price')).join('');
  }

  // ── exposure ────────────────────────────────────────────────────────────
  function s3Colour(bp) {          // stage-3 allowance per NOK lent: 0 → calm, 25 → amber, 100+ → red
    if (bp == null) return 'rgba(255,255,255,0.02)';
    const a = Math.min(1, Math.log10(1 + bp) / 2.2);
    return bp >= 60 ? `rgba(240,96,96,${0.12 + a * 0.45})` : bp >= 20 ? `rgba(245,166,35,${0.10 + a * 0.35})` : `rgba(79,195,247,${0.04 + a * 0.18})`;
  }
  // banks as rows, sectors as columns (largest first, the small ones folded into "other"); the column header carries
  // the sector's stress reading; a click on a sector ranks the banks by their exposure to it
  const HM_MAIN = ['households', 'cre', 'residential_dev', 'construction', 'seafood', 'agriculture', 'shipping', 'oil_offshore',
                   'power', 'manufacturing', 'trade_hospitality', 'services', 'tmt', 'transport'];
  let HM = { sort: null };
  function renderExposure(loans, names) {
    const latest = {};
    for (const r of loans) if (!latest[r.ticker] || r.period > latest[r.ticker]) latest[r.ticker] = r.period;
    const banks = Object.keys(latest);
    if (!banks.length) { $('#heatmap').innerHTML = '<tr><td class="empty">No exposure tables yet</td></tr>'; return; }
    const agg = {};
    for (const r of loans) {
      if (r.period !== latest[r.ticker] || r.sector === 'total') continue;
      const col = HM_MAIN.includes(r.sector) ? r.sector : 'other';
      const a = ((agg[r.ticker] ||= {})[col] ||= [0, 0, false]);
      a[0] += (r.gross_amortised || 0) + (r.fair_value || 0); a[1] += r.ecl_s3 || 0; if (r.ecl_s3 != null) a[2] = true;
    }
    const tot = Object.fromEntries(banks.map((b) => [b, Object.values(agg[b] || {}).reduce((s, a) => s + a[0], 0)]));
    const cols = [...HM_MAIN, 'other'].filter((c) => banks.some((b) => agg[b] && agg[b][c] && agg[b][c][0] > 0));
    const sname = Object.fromEntries(SECTORS.map(([id, nm]) => [id, nm])); sname.other = 'Other corporate';
    const ssig = Object.fromEntries(SECTORS.map(([id, , sig]) => [id, sig]));
    const share = (b, c) => agg[b] && agg[b][c] && tot[b] ? agg[b][c][0] / tot[b] : 0;
    const order = HM.sort ? [...banks].sort((x, y) => share(y, HM.sort) - share(x, HM.sort)) : [...banks].sort((x, y) => tot[y] - tot[x]);
    let h = '<tr><th class="l">Bank</th>' + cols.map((c) => {
      const rd = ssig[c] ? reading(ssig[c]) : null, st = rd ? stress(rd.v, rd.invert) : 'na';
      return `<th data-c="${c}" class="hmc${HM.sort === c ? ' on' : ''}" title="Rank the banks by their ${esc(sname[c])} share">${esc(sname[c] || c)}` +
        `<span class="per ${st}">${rd ? sgn(rd.v) + ' ' + esc(((META[ssig[c]] || {}).short || '').replace('Bankruptcies, ', 'bankr. ').replace('Bankruptcies', 'bankruptcies')) : '·'}</span></th>`;
    }).join('') + '</tr>';
    for (const b of order) {
      h += `<tr><td class="l">${BANKLINK(b, names[b] || b)}<small>${esc(latest[b])} · NOK ${fmtN(tot[b] / 1000, tot[b] < 1e4 ? 1 : 0)} bn</small></td>`;
      for (const c of cols) {
        const a = agg[b] && agg[b][c];
        if (!a || !a[0]) { h += '<td class="c na">·</td>'; continue; }
        const bp = a[2] ? 1e4 * a[1] / a[0] : null;
        h += `<td class="c" style="background:${s3Colour(bp)}" title="${esc(names[b] || b)} · ${esc(sname[c])}: NOK ${fmtN(a[0])} m${bp != null ? `, stage-3 allowance ${bp.toFixed(0)} bp` : ', no stage split'}">` +
             `<b class="num">${(100 * a[0] / tot[b]).toFixed(1)}%</b>${bp != null ? `<span class="num">${bp.toFixed(0)} bp</span>` : ''}</td>`;
      }
      h += '</tr>';
    }
    const t = $('#heatmap'); t.innerHTML = h;
    t.querySelectorAll('th[data-c]').forEach((th) => th.onclick = () => { HM.sort = HM.sort === th.dataset.c ? null : th.dataset.c; renderExposure(loans, names); });
    $('#hmAsof').textContent = `${banks.length} banks · latest loans-by-industry note · click a sector to rank`;
    $('#hmScale').innerHTML = 'stage-3 allowance per NOK lent: ' + [[5, '5 bp'], [25, '25'], [60, '60'], [120, '120+']]
      .map(([bp, l]) => `<span><i style="background:${s3Colour(bp)}"></i>${l}</span>`).join('') + ' · uncoloured: the note has no stage split';
    const notes = [...new Map(loans.filter((r) => r.note && r.period === latest[r.ticker]).map((r) => [r.ticker, r.note])).entries()];
    $('#hmNotes').textContent = notes.map(([b, n]) => `${names[b] || b}: ${n}.`).join(' ') +
      ' Read from each bank’s latest report; banks whose report has no industry table are missing (Instabank and Kraft Bank lend to households only).';
    const pool = {}; let nb = new Set();
    for (const r of loans) {
      if (r.period !== latest[r.ticker] || r.sector === 'total' || r.ecl_s3 == null) continue;
      const x = (pool[r.sector] ||= [0, 0]); x[0] += (r.gross_amortised || 0) + (r.fair_value || 0); x[1] += r.ecl_s3; nb.add(r.ticker);
    }
    const sys = Object.entries(pool).filter(([, [g]]) => g > 2000).map(([c, [g, s3]]) => [sname[c] || c, 1e4 * s3 / g]).sort((x, y) => y[1] - x[1]);
    $('#sysAsof').textContent = `${nb.size} banks with a stage split`;
    hbars($('#sysChart'), sys, (v) => v.toFixed(0) + ' bp');
    const dnbPer = [...new Set(loans.filter((r) => r.ticker === 'DNB' && r.source === 'hand-read').map((r) => r.period))].sort();
    if (dnbPer.length >= 2) {
      const [p0, p1] = dnbPer.slice(-2), by = (p) => { const m = {}; for (const r of loans) if (r.ticker === 'DNB' && r.period === p && r.sector !== 'total') m[r.sector] = (m[r.sector] || 0) + (r.ecl_s3 || 0); return m; };
      const a = by(p0), b2 = by(p1);
      const d = SECTORS.map(([id, nm]) => [nm, (b2[id] || 0) - (a[id] || 0)]).filter(([, v]) => Math.abs(v) >= 1).sort((x, y) => y[1] - x[1]);
      $('#shiftAsof').textContent = `${p0} → ${p1}`;
      bars($('#shiftChart'), d);
    }
  }
  function hbars(el, data, fmt) {
    const W = el.clientWidth || 380, rowH = 19, H = Math.max(120, data.length * rowH + 16), L = 170, R = 56;
    const mx = Math.max(...data.map(([, v]) => v), 1), sc = (W - L - R) / mx;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">`;
    data.forEach(([nm, v], i) => {
      const y = 8 + i * rowH, w = Math.max(1, v * sc), c = v >= 60 ? 'var(--hot)' : v >= 20 ? 'var(--warm)' : 'var(--s1)';
      s += `<text x="${L - 8}" y="${y + 11}" text-anchor="end" fill="var(--text3)" font-size="10">${esc(nm.length > 26 ? nm.slice(0, 25) + '…' : nm)}</text>` +
           `<rect x="${L}" y="${y + 2}" width="${w}" height="${rowH - 7}" rx="2" fill="${c}" opacity=".75"/>` +
           `<text x="${L + w + 5}" y="${y + 11}" fill="var(--text2)" font-size="10">${fmt(v)}</text>`;
    });
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
  }
  function bars(el, data) {
    const W = el.clientWidth || 380, rowH = 19, H = Math.max(120, data.length * rowH + 16), L = 150, R = 8;
    const mx = Math.max(...data.map(([, v]) => Math.abs(v)), 1), mid = L + (W - L - R) / 2, sc = ((W - L - R) / 2 - 42) / mx;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}"><line x1="${mid}" x2="${mid}" y1="0" y2="${H}" stroke="rgba(255,255,255,.18)"/>`;
    data.forEach(([nm, v], i) => {
      const y = 8 + i * rowH, w = Math.abs(v) * sc, x = v >= 0 ? mid : mid - w, c = v >= 0 ? 'var(--hot)' : 'var(--cool)';
      s += `<text x="${L - 8}" y="${y + 11}" text-anchor="end" fill="var(--text3)" font-size="10">${esc(nm.length > 24 ? nm.slice(0, 23) + '…' : nm)}</text>` +
           `<rect x="${x}" y="${y + 2}" width="${Math.max(1, w)}" height="${rowH - 7}" rx="2" fill="${c}" opacity=".75"/>` +
           `<text x="${v >= 0 ? x + w + 5 : x - 5}" y="${y + 11}" text-anchor="${v >= 0 ? 'start' : 'end'}" fill="var(--text2)" font-size="10">${v >= 0 ? '+' : '−'}${fmtN(Math.abs(v))}</text>`;
    });
    el.style.height = H + 'px'; el.innerHTML = s + '</svg>';
  }

  // ── what only exists for Norway's listed banks: for the league and the bank drawer ──────────────────────────────
  // The quarterly figures themselves are the drawer's "Quarterly results" (api.nordic_quarters); this adds the reader's
  // markers on the figures a careful reading questioned, the margins the banks publish, stage 3 and the loss allowance,
  // the posted products, Finanstilsynet's reports and our EPS forecast for the next quarter.
  function marks(m, keys) {
    let q = [], x = [], one = false;
    for (const k of keys) {
      const c = m[k]; if (!c) continue;
      if (c.status === 'single') one = true;
      if (c.status === 'disputed') q.push(`${k}: second reading ${c.alt == null ? 'empty' : fmtN(c.alt, 2)}`);
      if (c.flags && c.flags.length) x.push(`${k}: ${c.flags.join('; ')}`);
    }
    return (q.length ? `<span class="mk q" title="${esc(q.join('\n'))}">?</span>` : '') + (x.length ? `<span class="mk x" title="${esc(x.join('\n'))}">!</span>` : '') +
      (one && !q.length && !x.length ? '<span class="mk s" title="one reading so far — the second, careful reading has not run yet">·</span>' : '');
  }
  const SEV = { breach: 3, weakness: 2, recommendation: 1, none: 0 };
  const SEV_LAB = { breach: 'breach of rules', weakness: 'weakness', recommendation: 'recommendation', none: 'no grade' };
  let FSA = {}, NC = {}, BYT = {}, ISIN = {};
  const CUTOFF = new Date(Date.now() - 730 * 864e5).toISOString().slice(0, 10);
  function fsaRecent(t) {
    const recent = (FSA[t] || []).filter((x) => x.report_date >= CUTOFF);
    const worst = recent.reduce((w, x) => (SEV[x.severity] || 0) > (SEV[w] || 0) ? x.severity : w, 'none');
    return { recent, worst, score: recent.length ? (SEV[worst] || 0) * 10 + recent.length : null };
  }
  function fsaCell(t) {
    const { recent, worst } = fsaRecent(t);
    if (!recent.length) return '<span class="faint">—</span>';
    const cls = worst === 'breach' ? 'hot' : worst === 'weakness' ? 'warm' : 'muted';
    const tip = recent.map((x) => `${x.report_date}: ${SEV_LAB[x.severity] || x.severity}${x.credit ? ', credit' : ''} — ${(x.summary || '').slice(0, 160)}`).join('\n');
    return `<span class="${cls}" title="${esc(tip)}">${worst === 'breach' ? '▲' : worst === 'weakness' ? '◆' : '·'} ${recent.length}${recent.some((x) => x.credit) ? ' <small>credit</small>' : ''}</span>`;
  }
  function fsaItem(x) {
    const cls = x.severity === 'breach' ? 'hot' : x.severity === 'weakness' ? 'warm' : 'muted';
    const fs = (x.findings || []).filter((f) => f.severity !== 'none').slice(0, 3);
    return `<div class="fsa-item"><span class="num">${esc(x.report_date)}</span> <span class="${cls}">${esc(SEV_LAB[x.severity] || '')}</span>` +
      `${x.credit ? ' <span class="chip-s">credit</span>' : ''} <span class="muted">${esc((x.topics || []).join(' · '))}</span>` +
      `${x.source_url ? ` <a class="dlink" href="${esc(x.source_url)}" target="_blank" rel="noopener">report →</a>` : ''}` +
      (fs.length ? `<ul>${fs.map((f) => `<li><b>${esc(f.subtopic || f.topic || '')}</b> ${esc(f.finding)}</li>`).join('')}</ul>`
        : `<p class="muted">${esc((x.summary || '').slice(0, 320))}${(x.summary || '').length > 320 ? '…' : ''}</p>`) + '</div>';
  }
  function renderSupervision(rows, names) {
    const el = document.getElementById('fsaFeed'); if (!el) return;
    const recent = rows.filter((x) => x.source === 'tilsynsportalen').slice(0, 10);
    if (!recent.length) { el.innerHTML = '<div class="empty">No supervision reports yet</div>'; return; }
    el.innerHTML = recent.map((x) => `<div class="panel fsa-card"><div class="bh"><div class="bn">${BANKLINK(x.ticker, names[x.ticker] || x.ticker)}</div>` +
      `<div class="bp">${esc(x.report_type || '')}</div></div>${fsaItem(x)}</div>`).join('');
  }
  function ncCell(t) {
    const n = NC[t];
    if (!n || n.eps_mid == null) return '<span class="faint">—</span>';
    const sp = n.surprise_pct, cls = sp == null ? 'muted' : Math.abs(sp) < 5 ? 'flat' : sp > 0 ? 'cool' : 'hot';
    const tip = `${n.period} ${n.fiscal_year}: our EPS ${(+n.eps_mid).toFixed(2)} (${(+n.eps_low).toFixed(2)}–${(+n.eps_high).toFixed(2)})` +
      (n.consensus_eps != null ? ` vs consensus ${(+n.consensus_eps).toFixed(2)} from ${n.consensus_n} analyst${n.consensus_n > 1 ? 's' : ''}` : ', no consensus yet') +
      (n.report_date ? `; report ${n.report_date}` : '');
    return `<span title="${esc(tip)}">${(+n.eps_mid).toFixed(2)}${n.consensus_eps != null ? ` <span class="faint">vs ${(+n.consensus_eps).toFixed(2)}</span>` : ''}` +
      `${sp != null && Math.abs(sp) < 200 ? ` <span class="${cls}">${sp >= 0 ? '+' : '−'}${Math.abs(sp).toFixed(0)}%</span>` : ''}</span>`;
  }
  // ── staff: FTEs, cost and income per FTE (api.bank_fte, ENEXT sql/banks_fte.sql; T-04) ──
  // structural jumps the view's header names: mergers and sales move the FTE count, they are not hiring or cuts
  const FTE_JUMPS = { SB1NO: { '2024Q4': 'the merger of SR-Bank and Sørlandet', '2026Q3': 'the sale of 55 % of a subsidiary' },
                      SBNOR: { '2025Q2': 'the merger of Sparebanken Vest and Sparebanken Sør' },
                      SKUE: { '2024Q3': 'a merger', '2025Q4': 'a merger' } };
  let FTE = {}, FTE_NEWEST = null;
  const qIdx = (p) => +p.slice(0, 4) * 4 + +p.slice(-1);
  function fteBuild(rows) {
    FTE = {};
    for (const r of rows || []) (FTE[r.ticker] ||= []).push({ ...r, fte: r.fte == null ? null : +r.fte });
    for (const [t, rs] of Object.entries(FTE)) {
      rs.sort((a, b) => a.period < b.period ? -1 : 1);
      const at = Object.fromEntries(rs.map((r) => [qIdx(r.period), r]));
      // implausible: under 5 FTEs (a figure in thousands) or a lone spike (a parent-bank count); per FTE also when the cost
      // per FTE falls outside the reader's NOK 0.5–6 m (a misread cost line)
      for (const r of rs) {
        r.bad = !(r.fte >= 5);
        r.costBad = r.cost_per_fte_mnok != null && (+r.cost_per_fte_mnok < 0.5 || +r.cost_per_fte_mnok > 6);
      }
      rs.forEach((r, j) => {            // the nearest plausible quarter on each side
        const p = rs.slice(0, j).reverse().find((x) => !x.bad), n = rs.slice(j + 1).find((x) => !x.bad);
        const nb = [p, n].filter(Boolean).map((x) => x.fte);
        if (!r.bad && nb.length === 2 && (r.fte * 1.25 < Math.min(...nb) || r.fte > 1.25 * Math.max(...nb))) r.bad = true;
      });
      for (const r of rs) {
        const i = qIdx(r.period), p = at[i - 1], y = at[i - 4];
        r.perOk = !r.bad && !r.costBad && !(p && p.bad);              // per FTE uses the mean of this and the last quarter's FTEs
        r.yoyOk = !r.bad && !!y && !y.bad && r.fte_yoy_pct != null;
        r.jump = Object.entries(FTE_JUMPS[t] || {}).filter(([q]) => qIdx(q) > i - 4 && qIdx(q) <= i).map(([q, why]) => `${q}: ${why}`).join('; ');
        r.big = r.yoyOk && !r.jump && Math.abs(+r.fte_yoy_pct) >= 15;   // unexplained: often a merger or a sale all the same
        if (!FTE_NEWEST || r.period > FTE_NEWEST) FTE_NEWEST = r.period;
      }
    }
  }
  const fteLast = (t) => { const rs = FTE[String(t || '').toUpperCase()]; return rs && rs.length ? rs[rs.length - 1] : null; };
  const FTE_BAD = '<span class="mk x" title="implausible: a figure in thousands, a parent-bank count or a lone spike — not used">!</span>';
  function fteMarks(r, jump = true) {
    return (r.fte_flagged && !r.bad ? '<span class="mk q" title="the two readings disagree or the reader flagged the figure">?</span>' : '') +
      (jump && r.jump ? `<span class="mk q" title="${esc('structural, not hiring or cuts — ' + r.jump)}">‡</span>` : '') +
      (jump && r.big ? '<span class="mk s" title="a change this size is often a merger or a sale: check the report before reading it as hiring or cuts">*</span>' : '');
  }
  const fteOld = (r) => r.period < FTE_NEWEST ? ` <small class="faint">${esc(r.period)}</small>` : '';
  function yoyCell(r) {
    if (!r.yoyOk) return '';
    const v = +r.fte_yoy_pct, cls = r.jump ? 'faint' : v <= -3 ? 'cool' : v >= 5 ? 'warm' : 'muted';
    return ` <small class="${cls}">${(v >= 0 ? '+' : '−') + Math.abs(v).toFixed(Math.abs(v) < 10 ? 1 : 0)}%</small>`;
  }
  function fteCell(t, k) {
    const r = fteLast(t); if (!r) return '<span class="faint">—</span>';
    if (r.bad) return '<span class="faint">?</span>' + FTE_BAD;
    if (k === 'fte') return fmtN(r.fte) + yoyCell(r) + fteMarks(r) + fteOld(r);
    const v = r[k]; if (v == null) return '<span class="faint">—</span>';
    return r.perOk ? (+v).toFixed(2) + fteMarks(r, false) + fteOld(r) : `<span class="faint" title="${r.costBad ? 'the cost per FTE is implausible: a misread cost line' : 'last quarter\'s FTE figure is implausible'}">?</span>`;
  }
  function fteScore(t, k) { const r = fteLast(t); return !r || r.bad || r[k] == null || (k !== 'fte' && !r.perOk) ? null : +r[k]; }
  function staffPanel(t) {
    const rs = (FTE[t] || []).slice(-8); if (!rs.length) return '';
    const per = (r, k) => r[k] == null ? '<span class="faint">—</span>' : r.perOk ? (+r[k]).toFixed(2) : '<span class="faint">?</span>';
    const row = (lab, f) => `<tr><td class="l">${lab}</td>${rs.map((r) => `<td class="num">${f(r)}</td>`).join('')}</tr>`;
    const jumps = Object.entries(FTE_JUMPS[t] || {}).map(([q, why]) => `${q}: ${why}`);
    return `<div class="panel span12"><h3><span><span class="g">☷</span>Staff</span><small>FTEs (årsverk) and what each earns and costs · from the quarterly reports</small></h3>
      <div class="ut-wrap"><table class="hist"><tr><th class="l"></th>${rs.map((r) => `<th>${esc(r.period)}</th>`).join('')}</tr>` +
      row('FTEs, quarter end', (r) => r.bad ? `<span class="faint">${fmtN(r.fte, r.fte < 10 ? 3 : 0)}</span>${FTE_BAD}` : fmtN(r.fte) + fteMarks(r)) +
      row('y/y', (r) => r.yoyOk ? yoyCell(r).replace(/^ /, '') : '<span class="faint">—</span>') +
      row('Cost per FTE, NOK m a year', (r) => per(r, 'cost_per_fte_mnok')) +
      row('Income per FTE, NOK m a year', (r) => per(r, 'income_per_fte_mnok')) +
      row('Cost/income, %', (r) => r.cost_income_ratio_pct == null ? '<span class="faint">—</span>' : (+r.cost_income_ratio_pct).toFixed(1)) +
      `</table></div><p class="note">The quarter's costs and income × 4 over the mean of this and the last quarter's FTEs. Costs per FTE run NOK 2–3 m a year
        at almost every bank, the check that these are FTEs, not headcount. <span class="mk q">?</span> the readings disagree,
        <span class="mk q">‡</span> a merger or a sale, <span class="mk s">*</span> a change of 15 % or more we can't explain, ${FTE_BAD} implausible and left out.${jumps.length ? ' Structural jumps here: ' + esc(jumps.join('; ')) + '.' : ''}</p></div>`;
  }
  // a Norwegian listed bank's id in the drawer: its LEI when it files to the EBA hub, else its report key
  let IDS = {};
  const BANKLINK = (t, label) => IDS[t] ? `<span class="blink" data-bank="${esc(IDS[t])}" role="button" tabindex="0">${esc(label)}</span>` : esc(label);
  // the drawer's Norway panels for one listed bank
  function extras(t) {
    t = String(t || '').toUpperCase();
    const per = BYT[t], fsa = FSA[t] || [], n = NC[t], isin = ISIN[t];
    if (!per && !PRICED[t] && !fsa.length && !n && !FTE[t] && !NOTICES[t] && !NPL[t] && !homeOf(t).length) return '';
    const out = [];
    const pers = per ? Object.keys(per).filter((p) => per[p].cet1_ratio_pct || per[p].net_interest_income).sort().slice(-8) : [];
    const lines = [];
    const amt = (c) => fmtN(c.v, Math.abs(c.v) < 100 ? 1 : 0), pct2 = (c, p) => c.v.toFixed(2) + (per[p].margin_basis && per[p].margin_basis.v === 0 ? '†' : '');
    for (const [lab, k, f] of [['Stage 3, NOK m', 'stage3_gross_loans', amt], ['Loss allowance, NOK m', 'ecl_allowance_total', amt],
      ['Lending margin, retail %', 'lending_margin_retail_pct', pct2], ['Deposit margin, retail %', 'deposit_margin_retail_pct', pct2],
      ['Lending margin, corporate %', 'lending_margin_corporate_pct', pct2], ['Deposit margin, corporate %', 'deposit_margin_corporate_pct', pct2],
      ['Lending margin, total %', 'lending_margin_total_pct', pct2], ['Deposit margin, total %', 'deposit_margin_total_pct', pct2]])
      if (pers.some((p) => per[p][k])) lines.push([lab, k, f]);
    if (lines.length) out.push(`<div class="panel span12"><h3><span><span class="g">▤</span>From the quarterly reports · Norway</span><small>stage 3, the loss allowance and the margins the bank publishes</small></h3>
      <div class="ut-wrap"><table class="hist"><tr><th class="l"></th>${pers.map((p) => `<th>${esc(p)}</th>`).join('')}</tr>` +
      lines.map(([lab, k, f]) => `<tr><td class="l">${lab}</td>${pers.map((p) => { const c = per[p][k]; return `<td class="num">${c && c.v != null ? f(c, p) + marks(per[p], [k]) : '<span class="faint">—</span>'}</td>`; }).join('')}</tr>`).join('') +
      `</table></div><p class="note">Read twice from each report by DeepSeek. <span class="mk q">?</span> the readings disagree (the careful one is shown),
        <span class="mk x">!</span> a check failed, <span class="mk s">·</span> one reading so far. Margins against 3-month NIBOR as the bank states them; † = year to date.</p></div>`);
    const staff = staffPanel(t); if (staff) out.push(staff);
    const home = homeBlock(t);
    if (home) out.push(`<div class="panel span6"><h3><span><span class="g">⌂</span>Bankruptcies at home</span><small>its home county, the last 30 days · Brreg</small></h3>${home}</div>`);
    const notices = noticeBlock(t);
    if (notices) out.push(`<div class="panel span6"><h3><span><span class="g">✎</span>Rate changes it announced</span><small>its own notices on NewsWeb</small></h3>${notices}</div>`);
    const npl = nplBlock(t);
    if (npl) out.push(`<div class="panel span6"><h3><span><span class="g">⇣</span>Bad-loan sales</span><small>read from its stage 3 · consumer lenders</small></h3>${npl}</div>`);
    const posted = postedBlock(t);
    if (posted) out.push(`<div class="panel span6"><h3><span><span class="g">⇄</span>What it charges</span><small>Finansportalen, ${esc(PRICE_DATE || '')}</small></h3>${posted}</div>`);
    if (n || isin) out.push(`<div class="panel span6"><h3><span><span class="g">◷</span>The next quarter</span><small>our EPS forecast against consensus</small></h3>
      <div class="nb-next">${n ? `${n.period} ${n.fiscal_year}: ${ncCell(t)}` : '<span class="faint">No forecast for this bank yet</span>'}</div>
      ${isin && window.INTEL ? `<p class="note"><a class="dlink" style="margin-left:0" href="${INTEL.dossierHref(isin)}">The dossier: price, the report ahead, the bridge →</a></p>` : ''}</div>`);
    if (fsa.length) out.push(`<div class="panel span12"><h3><span><span class="g">⚖</span>What Finanstilsynet found</span><small>${fsa.length} report${fsa.length === 1 ? '' : 's'} · the latest four</small></h3>${fsa.slice(0, 4).map(fsaItem).join('')}</div>`);
    return out.join('');
  }

  // ── bankruptcies in the bank's home county (Brreg, ENEXT T-59): trailing 30 days, firms excl. sole proprietors ─────
  function homeBlock(t) {
    const cs = homeOf(t).filter((c) => (S['cr.no.brreg_konkurs_30d_' + c] || []).length);
    if (!cs.length) return '';
    const row = (c) => {
      const pts = S['cr.no.brreg_konkurs_30d_' + c], now = last(pts);
      const prev = pts.find((p) => p.t === now.t - 30 * 864e5);
      const ch = prev && prev.v ? (now.v / prev.v - 1) * 100 : null, st = stress(ch, false);
      return `<tr><td class="l">${esc(HOME[c][0])}</td><td class="num"><b>${fmtN(now.v)}</b></td>` +
        `<td class="num ${ch == null ? 'faint' : st}">${ch == null ? '—' : sgn(ch)}</td><td class="sp" style="width:42%">${spark(pts, CLR[ch == null ? 'na' : st])}</td></tr>`;
    };
    const asof = last(S['cr.no.brreg_konkurs_30d_' + cs[0]]);
    return `<div class="ut-wrap"><table class="hist"><tr><th class="l">County</th><th>30 days</th><th>vs 30 days before</th><th>since Oct</th></tr>` +
      cs.map(row).join('') + `</table></div><p class="note">Firms newly declared bankrupt, sole proprietorships left out, to ${esc(dayName(asof.t))}. ` +
      `County detail is collected live only <b>since 16 Dec 2026</b>: a bankrupt firm that has since been deleted has lost its address, so ` +
      `October and November 2026 are rebuilt from today's register (about 8 % of October's have no county any more) and there is nothing ` +
      `before October. Too short for a year-on-year reading; the test against the bank's corporate losses starts in 2027Q2.</p>`;
  }

  // ── rate changes the bank announced (its NewsWeb notices, ENEXT T-35 → api.bank_rate_notices) ─────────────────
  let NOTICES = {}, NPL = {};
  const PROD = { mortgage: 'Mortgages', deposit: 'Deposits' };
  const dShort = (d) => d ? new Date(String(d).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' }) : '';
  function noticeBuild(rows) {
    const by = {};
    for (const r of rows || []) {
      const m = ((by[r.ticker] ||= {})[r.message_id] ||= { date: r.published_at, rows: [] });
      m.rows.push(r);
    }
    NOTICES = Object.fromEntries(Object.entries(by).map(([t, ms]) => [t, Object.values(ms).sort((a, b) => b.date < a.date ? -1 : 1)]));
  }
  function noticeBlock(t) {
    const ms = NOTICES[t]; if (!ms || !ms.length) return '';
    const pp = (r) => r.change_bp == null ? '?' : `${+r.change_bp > 0 ? '+' : +r.change_bp < 0 ? '−' : ''}${Math.abs(+r.change_bp / 100).toFixed(2)} pp`;
    const line = (m) => `<div style="margin:3px 0"><span class="muted">${esc(dShort(m.date))}</span> · ` + m.rows.map((r) =>
      `${esc(PROD[r.product] || r.product)} <b>${pp(r)}</b>${r.qualifier === 'up_to' ? ' <span class="faint">up to</span>' : r.qualifier === 'average' ? ' <span class="faint">on average</span>' : ''}` +
      (r.effective_existing ? ` <span class="faint">· existing ${r.product === 'deposit' ? 'accounts' : 'loans'} from ${esc(dShort(r.effective_existing))}</span>` : '')).join(' · ') + '</div>';
    const lag = ms.map((m) => m.rows.find((r) => r.product === 'mortgage' && r.effective_existing && r.decision_date))
      .filter(Boolean).map((r) => (Date.parse(r.effective_existing) - Date.parse(r.decision_date)) / 864e5);
    return ms.slice(0, 5).map(line).join('') + `<p class="note">${ms.length} notice${ms.length === 1 ? '' : 's'} since 2023, the latest five.` +
      (lag.length ? ` Existing mortgages reprice a median <b>${Math.round(lag.sort((a, b) => a - b)[Math.floor(lag.length / 2)])} days</b> after the decision (a rise needs six weeks' notice by law).` : '') + '</p>';
  }
  // ── bad-loan sales read from stage 3 (ENEXT T-51 → api.bank_npl_sale): stage 3 down > 10 % q/q, the allowance down,
  //    impairments still charged — for a consumer lender that is a portfolio sold (or a large write-off)
  function nplBuild(rows) { NPL = {}; for (const r of rows || []) (NPL[r.bank] ||= []).push(r); }
  function nplBlock(t) {
    const rs = (NPL[t] || []).slice().sort((a, b) => a.period < b.period ? 1 : -1).slice(0, 8);
    if (!rs.length) return '';
    const sales = (NPL[t] || []).filter((r) => r.npl_sale);
    return `<div class="ut-wrap"><table class="hist"><tr><th class="l">Quarter</th><th>Stage 3, m</th><th>q/q</th><th>Sold, m</th></tr>` +
      rs.map((r) => `<tr><td class="l">${esc(r.period)}${r.npl_sale ? ' <b class="warm">sale</b>' : ''}</td><td class="num">${fmtN(+r.stage3, 0)}</td>` +
        `<td class="num">${r.d_stage3_pct == null ? '—' : (r.d_stage3_pct > 0 ? '+' : r.d_stage3_pct < 0 ? '−' : '') + Math.abs(+r.d_stage3_pct).toFixed(1) + ' %'}</td>` +
        `<td class="num">${r.implied_sold != null ? '≈ ' + fmtN(+r.implied_sold, 0) : '<span class="faint">—</span>'}</td></tr>`).join('') +
      `</table></div><p class="note">${sales.length ? `${sales.length} sale${sales.length === 1 ? '' : 's'} since 2024.` : 'No sale flagged yet.'} A sale is stage 3 falling more than 10 % with the allowance down while impairments are still charged; ` +
      `the amount is that fall plus the quarter's usual inflow, good to about ±40 %. The bank's own release says it first.</p>`;
  }

  // ── posted prices (Finansportalen; ENEXT research/banks/pricing.py) ───────
  // the headline rule mirrors pricing.py: own brand, best standard loan / savings rate, special products left out
  const NOT_HEAD = /bsu|boligspar|pensjon|grønn|grønt|miljø|binding|bundet|særvilkår|depositum|ungdom|\bung\b|student|tobb|bate|nbbo|abbl|medlem|tomt|hytte|fritid|\bbygg/i;
  const ownerOf = (l) => { const m = /\(([^()]*)\)\s*$/.exec(l); return m ? m[1] : l; };
  const brandOf = (l) => l.replace(/\s*\([^()]*\)\s*$/, '');
  const KIND = { mortgage: 'Mortgage', deposit: 'Savings' };
  let PRICED = {}, PRICE_DATE = null;
  function postedBlock(t) {
    const b = PRICED[t]; if (!b) return '';
    const line = (kind) => {
      const rs = b.all.filter((r) => r.kind === kind).sort((x, y) => kind === 'mortgage' ? x.rate_eff - y.rate_eff : y.rate_eff - x.rate_eff);
      if (!rs.length) return '';
      return `<div><span class="k">${KIND[kind]}</span>` + rs.map((r) => {
        const s = `${esc(r.product)}${ownerOf(r.lender) !== r.lender ? ` <span class="faint">(${esc(brandOf(r.lender))})</span>` : ''} ${r.rate_eff.toFixed(2)}`;
        return r.headline ? `<b>${s}</b>` : s;
      }).join(' · ') + '</div>';
    };
    return `<div class="posted"><div class="tiles-h" style="margin:0 0 4px">Posted on Finansportalen, ${esc(PRICE_DATE)} · effective %</div>${line('mortgage')}${line('deposit')}</div>`;
  }
  function renderPricing(rows, events, names) {
    const board = $('#priceBoard'), feed = $('#priceFeed');
    if (!rows.length) { board.innerHTML = '<div class="empty">No posted prices yet</div>'; feed.innerHTML = ''; return; }
    PRICE_DATE = rows[0].obs_date;
    const mkt = {}; PRICED = {};
    for (const r of rows) {
      if (r.ticker === 'MARKET') { mkt[r.kind] = r; continue; }
      const b = (PRICED[r.ticker] ||= { t: r.ticker, mortgage: null, deposit: null, brands: { mortgage: {}, deposit: {} }, all: [] });
      b.all.push(r);
      if (r.headline) { b[r.kind] = r; continue; }
      if (ownerOf(r.lender) === r.lender || NOT_HEAD.test(r.product) || (r.kind === 'mortgage' && r.category !== 'Standardlån')) continue;
      const k = brandOf(r.lender), cur = b.brands[r.kind][k];             // another brand's best offer: a hollow dot
      if (!cur || (r.kind === 'mortgage' ? r.rate_eff < cur.rate_eff : r.rate_eff > cur.rate_eff)) b.brands[r.kind][k] = r;
    }
    for (const b of Object.values(PRICED))       // a brand that carries the headline (no own-brand offer) is not drawn twice
      for (const kind of ['mortgage', 'deposit']) if (b[kind]) delete b.brands[kind][brandOf(b[kind].lender)];
    const banks = Object.values(PRICED).sort((a, b) => (a.mortgage ? a.mortgage.rate_eff : 99) - (b.mortgage ? b.mortgage.rate_eff : 99)
      || (b.deposit ? b.deposit.rate_eff : 0) - (a.deposit ? a.deposit.rate_eff : 0));
    const polPt = last(S['pol.no'] || []), pol = polPt ? polPt.v : null;
    const W = board.clientWidth || 800, narrow = W < 560, rowH = 22, T = 30, B = 26, L = narrow ? 104 : 200, R = 40;
    const H = T + banks.length * rowH + B;
    const brandPts = (b, kind) => Object.values(b.brands[kind]);
    const vals = banks.flatMap((b) => [b.mortgage, b.deposit, ...brandPts(b, 'mortgage'), ...brandPts(b, 'deposit')]).filter(Boolean).map((r) => r.rate_eff);
    if (pol != null) vals.push(pol);
    const lo = Math.max(0, Math.floor(Math.min(...vals) - 0.25)), hi = Math.ceil(Math.max(...vals) + 0.25);
    const x = (v) => L + ((v - lo) / (hi - lo)) * (W - L - R), yc = (i) => T + i * rowH + rowH / 2;
    const MC = 'var(--s3)', DC = 'var(--s1)';
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">`;
    const tick = narrow ? 2 : hi - lo > 6 ? 1 : 0.5;
    for (let v = lo; v <= hi; v += tick) {
      s += `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 6}" y2="${H - B + 4}" stroke="var(--grid)"/>` +
           `<text x="${x(v)}" y="${H - 8}" text-anchor="middle" fill="var(--text4)" font-size="9">${v.toFixed(v % 1 ? 1 : 0)}${narrow ? '' : ' %'}</text>`;
    }
    // policy label centred above; the savings median's label sits left of its line, the mortgage median's right of it
    const ref = (v, color, dash, label, anchor) => v == null ? '' :
      `<line x1="${x(v)}" x2="${x(v)}" y1="${T - 6}" y2="${H - B + 4}" stroke="${color}" ${dash ? `stroke-dasharray="${dash}"` : ''} opacity=".8"/>` +
      `<text x="${x(v) + (anchor === 'end' ? -3 : anchor === 'start' ? 3 : 0)}" y="${anchor === 'middle' ? T - 18 : T - 8}" text-anchor="${anchor}" fill="${color}" font-size="9">${esc(label)}</text>`;
    s += ref(pol, 'var(--amber)', null, `policy ${pol != null ? pol.toFixed(2) : ''}`, 'middle');
    if (mkt.deposit) s += ref(mkt.deposit.rate_eff, DC, '3 3', `${narrow ? '' : 'median '}${mkt.deposit.rate_eff.toFixed(2)}`, 'end');
    if (mkt.mortgage) s += ref(mkt.mortgage.rate_eff, MC, '3 3', `${narrow ? '' : 'median '}${mkt.mortgage.rate_eff.toFixed(2)}`, 'start');
    banks.forEach((b, i) => {
      const y = yc(i), nm = names[b.t] || b.t, lab = narrow ? b.t : (nm.length > 30 ? nm.slice(0, 29) + '…' : nm);
      s += `<rect x="0" y="${y - rowH / 2}" width="${W}" height="${rowH}" fill="${i % 2 ? 'rgba(255,255,255,0.018)' : 'transparent'}"/>` +
           `<text x="${L - 10}" y="${y + 3.5}" text-anchor="end" fill="var(--text2)" font-size="10.5">${esc(lab)}</text>`;
      if (b.mortgage && b.deposit) s += `<line x1="${x(b.deposit.rate_eff)}" x2="${x(b.mortgage.rate_eff)}" y1="${y}" y2="${y}" stroke="rgba(255,255,255,.2)" stroke-width="2"/>`;
      for (const r of brandPts(b, 'deposit')) s += `<circle cx="${x(r.rate_eff)}" cy="${y}" r="3.6" fill="var(--bg0)" stroke="${DC}" stroke-width="1.3"/>`;
      for (const r of brandPts(b, 'mortgage')) s += `<circle cx="${x(r.rate_eff)}" cy="${y}" r="3.6" fill="var(--bg0)" stroke="${MC}" stroke-width="1.3"/>`;
      if (b.deposit) { const dx = x(b.deposit.rate_eff), edge = dx - L < 34;     // at the left edge the label goes right of the dot
        s += `<circle cx="${dx}" cy="${y}" r="4.6" fill="${DC}"/>` +
          `<text x="${edge ? dx + 8 : dx - 8}" y="${y + 3.5}" text-anchor="${edge ? 'start' : 'end'}" fill="var(--text3)" font-size="9.5">${b.deposit.rate_eff.toFixed(2)}</text>`; }
      if (b.mortgage) s += `<circle cx="${x(b.mortgage.rate_eff)}" cy="${y}" r="4.6" fill="${MC}"/>` +
        `<text x="${x(b.mortgage.rate_eff) + 8}" y="${y + 3.5}" fill="var(--text3)" font-size="9.5">${b.mortgage.rate_eff.toFixed(2)}</text>`;
      else if (!narrow) s += `<text x="${x(hi) - 2}" y="${y + 3.5}" text-anchor="end" fill="var(--text4)" font-size="9">no mortgage listed</text>`;
    });
    board.style.height = H + 'px';
    board.innerHTML = s + '</svg><div class="tt"></div>';
    const svg = board.querySelector('svg'), tt = board.querySelector('.tt');
    const offer = (r) => `${r.rate_eff.toFixed(2)} % <span class="faint">${esc(r.product)}${ownerOf(r.lender) !== r.lender ? ' · ' + esc(brandOf(r.lender)) : ''}</span>`;
    board.onmousemove = (e) => {
      const rc = svg.getBoundingClientRect(), py = (e.clientY - rc.top) * (H / rc.height), i = Math.floor((py - T) / rowH);
      const b = banks[i]; if (!b) { tt.style.display = 'none'; return; }
      const br = (kind) => brandPts(b, kind).map((r) => `<br>&nbsp;&nbsp;${esc(brandOf(r.lender))}: ${r.rate_eff.toFixed(2)} %`).join('');
      tt.innerHTML = `<b>${esc(names[b.t] || b.t)}</b><br><i style="background:${MC}"></i>Mortgage ${b.mortgage ? offer(b.mortgage) : '—'}${br('mortgage')}` +
        `<br><i style="background:${DC}"></i>Savings ${b.deposit ? offer(b.deposit) : '—'}${br('deposit')}` +
        (b.mortgage && b.deposit ? `<br>Posted spread <b>${(b.mortgage.rate_eff - b.deposit.rate_eff).toFixed(2)} pp</b>` : '') +
        (b.mortgage && mkt.mortgage ? ` · mortgage vs median <b>${sgnPp(b.mortgage.rate_eff - mkt.mortgage.rate_eff)}</b>` : '');
      tt.style.display = 'block';
      tt.style.left = Math.min(rc.width - tt.offsetWidth - 4, Math.max(0, (e.clientX - rc.left) + 14)) + 'px';
      tt.style.top = Math.max(0, (yc(i) / H) * rc.height - tt.offsetHeight - 8) + 'px';
    };
    board.onmouseleave = () => { tt.style.display = 'none'; };
    $('#pbAsof').textContent = `${PRICE_DATE} · ${banks.length} banks · sorted by mortgage rate`;
    $('#pbLegend').innerHTML = `<span><i style="background:${DC};height:8px;width:8px;border-radius:50%"></i>Savings, own brand</span>` +
      `<span><i style="background:${MC};height:8px;width:8px;border-radius:50%"></i>Mortgage, own brand</span>` +
      `<span><i style="border:1.3px solid var(--text3);height:8px;width:8px;border-radius:50%;background:none"></i>Other brands</span>` +
      `<span><i style="background:var(--amber)"></i>Policy rate</span><span><i style="border-top:1px dashed var(--text3);background:none"></i>Median lender</span>`;
    const sum = `<div class="pf-sum">${esc(PRICE_DATE)}: the median lender posts <b>${mkt.mortgage ? mkt.mortgage.rate_eff.toFixed(2) : '—'} %</b> on a floating
      mortgage (${mkt.mortgage ? mkt.mortgage.n_offers : '?'} lenders) and <b>${mkt.deposit ? mkt.deposit.rate_eff.toFixed(2) : '—'} %</b> on savings
      (${mkt.deposit ? mkt.deposit.n_offers : '?'})${pol != null ? `; the policy rate is <b>${pol.toFixed(2)} %</b>` : ''}.</div>`;
    feed.innerHTML = sum + (events.length ? events.map((e) => {
      const m = +e.median_change, rng = e.n_products > 1 && e.min_change !== e.max_change ? ` (${sgnPp(+e.min_change)} … ${sgnPp(+e.max_change)})` : '';
      return `<div class="pf-row"><span class="d num">${esc(e.obs_date)}</span><span class="b">${esc(names[e.ticker] || e.ticker)}` +
        `<small>${KIND[e.kind] || e.kind} · ${e.n_products} product${e.n_products > 1 ? 's' : ''}${rng}</small></span>` +
        `<span class="num ${m > 0 ? 'up' : 'dn'}">${sgnPp(m)}</span></div>`;
    }).join('') : '<div class="empty">No posted price has changed since the record began on 29 October 2026. A repricing lands here the evening it reaches Finansportalen.</div>');
  }
  const sgnPp = (v) => (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(2) + ' pp';

  // ── households ──────────────────────────────────────────────────────────
  function renderHouseholds() {
    const since = Date.UTC(2015, 0, 1), cut = (a) => a.filter((p) => p.t >= since);
    const credit = [{ name: 'Mortgages', color: 'var(--s1)', pts: cut(yoyLevel('cr.no.hh_mortgages')) },
                    { name: 'Unsecured', color: 'var(--s3)', pts: cut(yoyLevel('cr.no.hh_unsecured')) },
                    { name: 'Credit cards', color: 'var(--s2)', pts: cut(yoyLevel('cr.no.hh_cards')) }];
    lineChart($('#hhCredit'), credit, { yFmt: (v) => v.toFixed(0), unit: '%' }); legend($('#hhCreditLeg'), credit);
    const rates = [{ name: 'Policy rate', color: 'var(--amber)', pts: cut(levels('pol.no')) },
                   { name: 'New mortgages', color: 'var(--s1)', pts: cut(levels('cr.no.rate_new_mortgage')) },
                   { name: 'New other loans', color: 'var(--s3)', pts: cut(levels('cr.no.rate_new_other')) }];
    lineChart($('#hhRates'), rates, { yFmt: (v) => v.toFixed(1), zero: true, unit: ' %' }); legend($('#hhRatesLeg'), rates);
    const house = [{ name: 'House prices, % y/y', color: 'var(--s1)', pts: cut(yoyLevel('cr.no.house_prices')) },
                   { name: 'Unemployment, %', color: 'var(--s3)', pts: cut(levels('cr.no.unemployment')) }];
    lineChart($('#hhHouse'), house, { yFmt: (v) => v.toFixed(0) }); legend($('#hhHouseLeg'), house);
    const gjr = [{ name: 'Unsecured debt', color: '#e8eef7', pts: levels('cr.no.gjr_total') },
                 { name: 'Interest-bearing', color: 'var(--s3)', pts: levels('cr.no.gjr_interest') },
                 { name: 'Consumer loans', color: 'var(--s1)', pts: levels('cr.no.gjr_consumer_loans') },
                 { name: 'Cards revolving', color: 'var(--s2)', pts: levels('cr.no.gjr_card_revolving') }];
    lineChart($('#hhGjr'), gjr, { yFmt: (v) => v.toFixed(0), unit: ' bn' }); legend($('#hhGjrLeg'), gjr);
  }

  // ── bank funding: NOK FRN spreads at issue (T-58) ─────────────────────────────────────────────────────────────────
  // Monthly medians on few deals (senior ~6, covered ~2 a month), so the line is the deal-weighted mean of the last
  // three months' medians; covered dashed. A credit gauge, not a margin predictor (ENEXT docs/notes/T-44).
  function roll3(id, nid) {
    const m = monthly(id), n = monthly(nid), out = [];
    for (const k of m.keys()) {
      if (k < '2018-02') continue;                 // FIRDS began Jan 2018 (ENEXT sources/firds.py)
      let sw = 0, sv = 0, nn = 0;
      for (const i of [0, -1, -2]) { const v = m.get(ymShift(k, i)), w = n.get(ymShift(k, i)) || 0; if (v != null && w) { sv += v * w; sw += w; nn += w; } }
      if (sw) out.push({ k, t: kToT(k), v: sv / sw, n: nn });
    }
    return out;
  }
  function renderFunding() {
    const el = $('#fundChart'); if (!el) return;
    const sen = roll3('cr.no.frn_senior_new', 'cr.no.frn_senior_n'), cov = roll3('cr.no.frn_covered_new', 'cr.no.frn_covered_n');
    const lines = [{ name: 'Senior FRNs', color: 'var(--s1)', pts: sen, w: 1.8 },
                   { name: 'Covered FRNs', color: 'var(--s3)', pts: cov, dash: '4 3' }];
    lineChart(el, lines, { yFmt: (v) => v.toFixed(0), zero: true, bands: true, unit: ' bp' }); legend($('#fundLeg'), lines);
    const note = $('#fundNote'); if (!note) return;
    const ls = last(sen), lc = last(cov);
    if (!ls) { note.innerHTML = '<span class="muted">No FIRDS prints yet.</span>'; return; }
    const lo = sen.filter((p) => p.t >= Date.UTC(2021, 6, 1) && p.t <= Date.UTC(2022, 0, 1)).map((p) => p.v);
    const pk = sen.filter((p) => p.t >= Date.UTC(2022, 6, 1) && p.t <= Date.UTC(2024, 0, 1)).map((p) => p.v);
    note.innerHTML = `Latest three months to ${esc(monthName(ls.k))}: senior <b>NIBOR + ${ls.v.toFixed(0)} bp</b> (${ls.n} deals)` +
      (lc ? `, covered <b>+ ${lc.v.toFixed(0)} bp</b> (${lc.n}${lc.n < 5 ? ', too few to trust' : ''})` : '') + '.' +
      (lo.length && pk.length ? ` The 2022–23 squeeze took senior from ${Math.min(...lo).toFixed(0)} to ${Math.max(...pk).toFixed(0)} bp.` : '');
  }

  // ── start ──────────────────────────────────────────────────────────────────────────────────────────────────────
  // The chapter is hidden while another country is chosen, so the charts that size themselves to their panel are drawn
  // when it shows (and again on a resize).
  let LOANS = [], PRICE_ROWS = [], EVENTS = [], DRAWN = 0;
  const shown = () => { const el = document.getElementById('ladderBox'); return !!(el && el.getClientRects().length); };
  function drawSized(force) {
    if (!shown()) return;
    const w = (document.getElementById('histChart') || {}).clientWidth || 0;
    if (!force && DRAWN && Math.abs(DRAWN - w) < 2) return;
    DRAWN = w;
    for (const f of [renderHistory, renderFunding, renderHouseholds, () => renderExposure(LOANS, NAMES), () => renderPricing(PRICE_ROWS, EVENTS, NAMES)]) {
      try { f(); } catch (e) { console.error(e); }
    }
  }
  let resolveReady;
  const ready = new Promise((res) => { resolveReady = res; });
  async function init() {
    const ids = (a) => encodeURIComponent('{' + a.join(',') + '}');
    const pricingP = get('bank_pricing?select=obs_date&order=obs_date.desc&limit=1').then((d) => d && d[0]
      ? get(`bank_pricing?obs_date=eq.${d[0].obs_date}&select=obs_date,ticker,kind,lender,product,category,rate_eff,headline,n_offers`) : []);
    const [credit, brreg, market, fund, board, metrics, loans, inst, nc, fsa, priced, repricing, rbanks, fte, notices, npl] = await Promise.all([
      get(`rpc/world_history?ids=${ids(CREDIT)}&since=1995-01-01`),
      get(`rpc/world_history?ids=${ids(BRREG)}&since=2025-09-01`),
      get(`rpc/world_history?ids=${ids(MARKET)}&since=2014-01-01`),
      get(`rpc/world_history?ids=${ids(FUND)}&since=2018-01-01`),
      get(`world_board?series_id=in.(${[...CREDIT, ...BRREG, ...MARKET, ...FUND].join(',')})&select=series_id,short,unit,frequency,last_date,stale`),
      get('bank_metrics?select=ticker,period,metric,value,status,alt_value,flags,source'),
      get('bank_sector_loans?select=ticker,period,row_label,sector,gross_amortised,fair_value,ecl_s1,ecl_s2,ecl_s3,net,note,source'),
      get(`instruments?ticker=in.(${BANKS.join(',')})&select=ticker,name,isin`),
      get(`nowcast_latest?ticker=in.(${BANKS.join(',')})&variant=eq.guided&select=ticker,fiscal_year,period,eps_mid,eps_low,eps_high,consensus_eps,consensus_n,surprise_pct,report_date`),
      get('bank_supervision?select=ticker,report_date,report_type,conclusion,severity,credit,topics,summary,findings,source_url,source&order=report_date.desc'),
      pricingP,
      get('bank_pricing_events?order=obs_date.desc,ticker&limit=80'),
      get('nordic_report_banks?source=eq.newsweb&select=key,ticker,lei'),
      get('bank_fte?select=ticker,period,fte,fte_avg,fte_yoy_pct,cost_per_fte_mnok,income_per_fte_mnok,cost_income_ratio_pct,fte_flagged&order=ticker,period'),
      get('bank_rate_notices?select=message_id,ticker,product,change_bp,qualifier,effective_existing,decision_date,published_at&order=published_at.desc&limit=2000'),
      get('bank_npl_sale?select=bank,period,stage3,d_stage3_pct,npl_sale,implied_sold'),
    ]);
    fteBuild(fte); noticeBuild(notices); nplBuild(npl);
    for (const r of [...(credit || []), ...(brreg || []), ...(market || []), ...(fund || [])]) S[r.series_id] = r.dates.map((d, i) => ({ k: d.slice(0, 7), t: Date.parse(d + 'T00:00:00Z'), v: +r.vals[i] })).filter((o) => isFinite(o.v));
    for (const r of board || []) META[r.series_id] = r;
    ISIN = Object.fromEntries((inst || []).map((r) => [r.ticker, r.isin]));
    const hub = new Set(((await get('nordic_banks?select=*')) || []).map((b) => b.lei));
    IDS = Object.fromEntries((rbanks || []).filter((r) => r.ticker).map((r) => [r.ticker.toUpperCase(), r.lei && hub.has(r.lei) ? r.lei : 'key:' + r.key]));
    for (const r of fsa || []) (FSA[r.ticker] ||= []).push(r);
    for (const r of nc || []) {                       // the next unreported quarter per bank
      const k = r.fiscal_year * 10 + +r.period[1];
      if (!NC[r.ticker] || k < NC[r.ticker].k) NC[r.ticker] = { ...r, k };
    }
    for (const r of metrics || []) ((BYT[r.ticker] ||= {})[r.period] ||= {})[r.metric] = { v: r.value, status: r.status, alt: r.alt_value, flags: r.flags, src: r.source };
    LOANS = loans || []; PRICE_ROWS = priced || []; EVENTS = repricing || [];
    // the data pill: the credit series behind their usual publication lag
    const LIMIT = { D: 10, W: 14, M: 75, Q: 150 }, now = Date.now();
    const staleIds = (board || []).filter((r) => !/forced_req/.test(r.series_id) && r.last_date &&
      (now - Date.parse(r.last_date)) / 864e5 > (LIMIT[r.frequency] || 75)).map((r) => (r.short || r.series_id));
    const pill = $('#pillData'), n = Object.keys(S).length, stale = staleIds.length;
    if (pill) {
      if (stale) pill.title = 'Norwegian credit series behind their usual publication lag: ' + staleIds.join(', ');
      pill.className = 'meta-pill ' + (!n ? 'bad' : stale > 3 ? 'warn' : 'ok');
      $('#pillDataT').textContent = n ? `${n} credit series${stale ? ` · ${stale} stale` : ''}` : 'API unreachable';
    }
    const newest = (board || []).filter((r) => r.series_id.startsWith('cr.no.')).map((r) => r.last_date).sort().pop();
    const asof = $('#norwayAsof'); if (asof && newest) asof.textContent = 'credit data to ' + newest;
    // prices are needed by the drawer even before the chapter is drawn
    PRICED = {}; PRICE_DATE = PRICE_ROWS.length ? PRICE_ROWS[0].obs_date : null;
    for (const r of PRICE_ROWS) if (r.ticker !== 'MARKET') ((PRICED[r.ticker] ||= { t: r.ticker, all: [] }).all.push(r));
    for (const f of [renderLadder, renderSectors, () => renderSupervision(fsa || [], NAMES)]) { try { f(); } catch (e) { console.error(e); } }
    drawSized(true);
    resolveReady();
    document.dispatchEvent(new CustomEvent('bk:norway'));
    BK.onScope(() => setTimeout(() => drawSized(), 30));
    document.addEventListener('bk:norway-shown', () => setTimeout(() => drawSized(true), 30));
    let rt; window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => drawSized(), 200); });
  }
  window.BankNorway = { ready, extras, fsaCell, ncCell, fteCell, fteScore, fsaScore: (t) => fsaRecent(String(t || '').toUpperCase()).score,
    ncScore: (t) => { const n = NC[String(t || '').toUpperCase()]; return n && n.surprise_pct != null ? +n.surprise_pct : null; },
    has: (t) => !!(BYT[String(t || '').toUpperCase()] || FSA[String(t || '').toUpperCase()]) };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
