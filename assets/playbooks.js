/* Industry playbooks (ENEXT T-60, 2026-12-19): one panel per industry in focus that lists every observable we hold,
   its latest reading and date, the lead it is supposed to give, its test status and a link to where it is drawn.
   The vision's open-data terminal had these on four pages (world, banks, radar, dossier); this is the index.
   Status words: untested · in sample (tested on history, see the note) · live (a frozen call that the next reports grade)
   · not collected (a backlog task, nothing to read yet). Every new intel task adds its line here (vision.md).
   Data: api.world_snapshot (latest per World series), api.bank_*, api.shipping_guidance, api.world_chokepoint_snapshot,
   api.report_texts, api.nowcast_latest, api.ships_now, data/shipping/q4-2026-nowcast.json. Each row fetches on its own,
   so one failing table blanks one line, not the page. */
(() => {
  const API = 'https://api.slensvik.com';
  const $ = (s) => document.querySelector(s);
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const get = async (path) => {
    try { const r = await fetch(`${API}/${path}`, { headers: { Accept: 'application/json' } }); return r.ok ? r.json() : null; }
    catch (e) { return null; }
  };
  const count = async (path) => {
    try {
      const r = await fetch(`${API}/${path}`, { method: 'HEAD', headers: { Prefer: 'count=exact' } });
      const m = (r.headers.get('content-range') || '').match(/\/(\d+)/); return m ? +m[1] : null;
    } catch (e) { return null; }
  };
  const nf = (v, dp = 0) => (v == null || isNaN(v)) ? '—'
    : (+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp }).replace(/,/g, ' ');
  const sgn = (v, dp = 1, u = '%') => (v == null || isNaN(v)) ? '—' : (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(dp) + u;
  const day = (d) => d ? String(d).slice(0, 10) : '—';

  // the World series we quote, fetched in one request
  const SERIES = ['cr.no.bankrupt', 'cr.no.ecl_banks_s3', 'cr.no.gjr_card_revolving', 'cr.no.brreg_konkurs_mtd', 'cr.no.brreg_konkurs_mtd_yoy',
    'db.kred.fv_to_book', 'db.b2i.erc', 'db.acr.invested', 'nor.salmon', 'sh.bwet', 'sh.bdry', 'cmd.brent', 'pwr.no2', 'tr.no.alumina_imp_br'];
  let SNAP = null;
  const snap = async () => {
    if (!SNAP) SNAP = get(`world_snapshot?series_id=in.(${SERIES.join(',')})&select=series_id,last_date,last,chg_1m,chg_1y`)
      .then((rs) => Object.fromEntries((rs || []).map((r) => [r.series_id, r])));
    return SNAP;
  };
  const series = (id, fmt) => async () => {
    const r = (await snap())[id]; if (!r) return null;
    return { v: fmt(r), d: r.last_date };
  };
  let FROZEN = null;
  const frozen = () => FROZEN || (FROZEN = fetch('data/shipping/q4-2026-nowcast.json?v=20261216').then((r) => r.ok ? r.json() : null).catch(() => null));

  /* ── the playbooks ───────────────────────────────────────────────────────────────────────────────────────────────
     Each line: name, what is measured (src), note = the ENEXT docs/notes file behind the test (the repo is private, so not linked),
     , lead (what it should tell us early), status + the test behind it,
     where it is drawn (href), and read() → { v: reading html, d: date } or null. */
  const BOOKS = [
    { id: 'banks', name: 'Banks', glyph: '◧', tickers: 'DNB · SB1 banks · SPOL · MING · INSTA · KRAB · Nordic consumer lenders',
      drives: 'Net interest income (rates × repricing lag), credit losses, funding cost, bad-loan sales.',
      lines: [
        { name: 'Credit-stress ladder', src: 'SSB, Finanstilsynet, Norges Bank lending survey, gjeldsregisteret · World source credit',
          lead: 'Stress climbing from households to firms before banks book it', status: 'in sample',
          test: 'No lead on the listed banks’ own losses (T-32)', note: 'T-32-credit-losses-do-the-new-series-lead-the.md',
          href: 'banks.html#ladder',
          read: series('cr.no.bankrupt', (r) => `${nf(r.last)} bankruptcies <small>SSB month · ${sgn(r.chg_1y)} y/y</small>`) },
        { name: 'Brreg bankruptcies', src: 'Enhetsregisteret, new konkurs flags by konkursdato · World source brreg',
          lead: 'SSB’s monthly count 8–11 days early, up to 5 weeks on the month’s first days', status: 'in sample',
          test: 'Matches SSB within 0–3 % in 11 of 12 months (T-42)', note: 'T-42-brreg-insolvency.md',
          href: 'banks.html#ladder',
          read: async () => {
            const s = await snap(), m = s['cr.no.brreg_konkurs_mtd'], y = s['cr.no.brreg_konkurs_mtd_yoy']; if (!m) return null;
            return { v: `${nf(m.last)} so far this month <small>${y ? sgn(y.last) + ' vs last year' : ''}</small>`, d: m.last_date };
          } },
        { name: 'Rate notices', src: 'The banks’ own NewsWeb rate-change notices (api.bank_rate_notices)',
          lead: 'Next quarter’s NII: the change reprices loans ~67 days later', status: 'live',
          test: 'Pass-through 0.95–1.06× in every bank (T-22); the bank cards use the lag, graded on Q4 2026 (T-36)',
          note: 'T-36-bank-nowcast-repricing-dates.md', href: 'banks.html#pricing',
          read: async () => {
            const r = await get('bank_rate_notices?select=ticker,product,change_bp,published_at&order=published_at.desc&limit=1');
            if (!r || !r[0]) return null; const x = r[0];
            return { v: `${esc(x.ticker)} ${esc(x.product)} ${sgn(x.change_bp, 0, ' bp')}`, d: x.published_at };
          } },
        { name: 'Posted prices, repricing', src: 'Finansportalen’s posted loan and deposit rates, daily (api.bank_pricing_changes)',
          lead: 'Who moves first and by how much, before the notice or the report', status: 'untested',
          test: 'Record began 29 Oct 2026, too short', href: 'banks.html#pricing',
          read: async () => {
            const r = await get('bank_pricing_changes?select=obs_date,ticker,kind,change&order=obs_date.desc&limit=1');
            if (!r || !r[0]) return null; const x = r[0];
            const n = await count(`bank_pricing_changes?obs_date=gte.${new Date(Date.now() - 30 * 864e5).toISOString().slice(0, 10)}`);
            return { v: `${nf(n)} changes in 30 days <small>last ${esc(x.ticker)} ${esc(x.kind)} ${sgn(x.change, 2, ' pp')}</small>`, d: x.obs_date };
          } },
        { name: 'Bad-loan sales (incl. Nordic consumer lenders)', src: 'Stage 3 down >10 % q/q with the allowance down, from the reports (api.bank_npl_sale)',
          lead: 'A sale flatters the quarter’s stage 3 and books a one-off; debt buyers’ purchases follow', status: 'in sample',
          test: '6 of 6 flags in 2024Q1–2026Q3 were real sales (T-51)', note: 'T-51-banks-npl-sale-flag.md',
          href: 'banks.html#banks',
          read: async () => {
            const r = await get('bank_npl_sale?npl_sale=is.true&select=name,period,implied_sold,currency&order=period.desc&limit=3');
            if (!r || !r.length) return null; const p = r[0].period;
            const same = r.filter((x) => x.period === p);
            return { v: `${p}: ${same.map((x) => `${esc(x.name)} ≈${nf(x.implied_sold)} ${esc(x.currency)}m`).join(' · ')}`, d: null, dLabel: p };
          } },
        { name: 'Debt buyers’ quarters', src: 'Kredinor, B2 Impact, Axactor, ACR from their own reports (api.debt_buyer_quarters · db.*)',
          lead: 'What the banks’ bad loans fetch: invested, ERC, fair value to book', status: 'untested',
          test: 'Series since 2024Q1, 59 points (T-52)', note: 'T-52-debt-buyers-series.md', href: 'world.html#matrix',
          read: series('db.kred.fv_to_book', (r) => `Kredinor FV/book ${nf(r.last, 3)}`) },
        { name: 'Sector flags (early reporters)', src: 'Early reporters’ credit losses → the late reporters’ (frozen Q4 2026)',
          lead: 'The sector’s direction of losses a few weeks early', status: 'live',
          test: 'Right on direction, not on single banks (T-41); Q4 2026 frozen before 30 Jan (T-50)',
          note: 'T-41-banks-do-early-reporters-credit-losses-p.md', href: 'banks.html#sectors',
          read: async () => {
            const n = await count('bank_sector_flags'); if (!n) return { v: '<span class="faint">freezes as the Q4 reports land</span>', d: null };
            return { v: `${nf(n)} flags frozen`, d: null };
          } },
        { name: 'Bank EPS nowcast', src: 'Our quarter cards: NII from pol.no with the repricing lag, fees, losses (api.nowcast_latest)',
          lead: 'EPS against consensus before the report', status: 'live',
          test: 'Q4 2026 graded on the reports, both timings (T-36)', href: 'banks.html#banks',
          read: async () => {
            const r = await get('nowcast_latest?variant=eq.guided&surprise_pct=not.is.null&select=ticker,asof_date,surprise_pct,segments&limit=200');
            const b = (r || []).filter((x) => (x.segments || []).some((s) => s.key === 'NII'));
            if (!b.length) return null; const avg = b.reduce((a, x) => a + x.surprise_pct, 0) / b.length;
            return { v: `${b.length} banks · avg ${sgn(avg)} vs consensus`, d: b[0].asof_date };
          } },
        { name: 'Funding gauge', src: 'NOK bank FRN spreads at issue, ESMA FIRDS (2,483 ISINs, 107 issuers)',
          lead: 'Funding cost before it shows in NII', status: 'not collected',
          test: 'Feasible (T-44); build is T-58', note: 'T-44-bank-funding-frn-spreads-at-issue-from-e.md', href: null, read: null },
      ] },
    { id: 'shipping', name: 'Shipping', glyph: '⚓', tickers: 'FRO · OET · HAFNI · BWLPG · HAUTO',
      drives: 'Time-charter equivalent rates × days, fleet utilisation, routes and distance (chokepoints).',
      lines: [
        { name: 'Booked so far', src: 'Each results release’s booked share and rate for the next quarter (api.shipping_guidance)',
          lead: 'The quarter’s TCE, weeks before it ends', status: 'in sample',
          test: 'Booked × past actual/booked cuts FRO’s error 18 % → 5.7 % (T-40)', note: 'T-40-booked-so-far-tce-nowcast.md',
          href: 'world.html#shipping',
          read: async () => {
            const r = await get('shipping_guidance?booked_pct=not.is.null&select=ticker,segment,guided_q,booked_pct,booked_rate,report_date&order=report_date.desc&limit=1');
            if (!r || !r[0]) return null; const x = r[0];
            return { v: `${esc(x.ticker)} ${esc(x.segment)} ${esc(x.guided_q)}: ${nf(x.booked_pct * 100)} % at $${nf(x.booked_rate)}/d`, d: x.report_date };
          } },
        { name: 'TCE nowcast, Q4 2026 (frozen)', src: 'Booked rate, haircut and BWET-scaled unbooked days, frozen 15 Dec',
          lead: 'Spot TCE and EPS vs consensus per company', status: 'live',
          test: 'Graded on the Q4 releases, OET 17 Feb → FRO 26 Feb 2027', href: 'world.html#shipping',
          read: async () => {
            const f = await frozen(); if (!f) return null; const n = (f.nowcast || []).find((x) => x.ticker === 'FRO') || f.nowcast[0];
            return { v: `${f.nowcast.length} segments · ${esc(n.ticker)} ${esc(n.segment)} $${nf(n.primary)}/d`, d: f.frozen_at };
          } },
        { name: 'Höegh monthly trading updates', src: 'HAUTO’s monthly volume and rate update on NewsWeb (api.report_texts)',
          lead: 'Two of the quarter’s three months before the report', status: 'untested',
          test: 'Texts collected; not yet parsed into numbers', href: 'dossier.html?isin=NO0011082075',
          read: async () => {
            const r = await get('report_texts?isin=eq.NO0011082075&doc_kind=eq.update&select=published_at,title&order=published_at.desc&limit=1');
            if (!r || !r[0]) return null;
            return { v: esc(r[0].title.replace(/^.*?-\s*/, '')), d: r[0].published_at };
          } },
        { name: 'Chokepoint transits', src: 'IMF PortWatch daily transits, 7-day average vs last year (api.world_chokepoint_snapshot)',
          lead: 'Rerouting adds tonne-miles; a closed strait tightens the fleet', status: 'untested',
          test: 'Not tested against TCE yet (T-21 names it the second-best input)', note: 'T-21-shipping-an-osint-playbook-for-tanker-an.md',
          href: 'world.html#shipping',
          read: async () => {
            const r = await get('world_chokepoint_snapshot?select=name,latest_date,status,tanker_vs_ly');
            if (!r || !r.length) return null; const off = r.filter((x) => x.status && x.status !== 'normal');
            const d = r.map((x) => x.latest_date).sort().pop();
            return { v: `${r.length - off.length}/${r.length} normal${off.length ? ' <small>' + off.map((x) => esc(x.name)).join(', ') + '</small>' : ''}`, d };
          } },
        { name: 'Tanker spot proxy (BWET)', src: 'Breakwave tanker freight ETF, daily (World sh.bwet)',
          lead: 'The rate on the unbooked days', status: 'in sample',
          test: 'Scales Q3 TCE for the unbooked share in the T-40 nowcast', href: 'world.html#commodities',
          read: series('sh.bwet', (r) => `${nf(r.last, 0)} <small>${sgn(r.chg_1m)} 1m</small>`) },
        { name: 'Ships in Norwegian waters', src: 'Kystverket AIS, cargo ships and tankers, last 90 min (api.ships_now)',
          lead: 'Port calls and loadings at company sites', status: 'untested',
          test: 'Sampled since 16 Dec 2026', href: 'world.html#companies',
          read: async () => { const n = await count('ships_now'); return n == null ? null : { v: `${nf(n)} ships now`, d: new Date().toISOString() }; } },
      ] },
    { id: 'seafood', name: 'Seafood', glyph: '◆', tickers: 'SALM · MOWI · LSG · GSF',
      drives: 'Achieved salmon price × harvest volume − cost per kg.',
      lines: [
        { name: 'Salmon export price', src: 'SSB weekly export price, fresh salmon NOK/kg (World nor.salmon)',
          lead: 'The quarter’s price, but damped: NOK 1 on SSB moves EBIT/kg NOK 0.36–0.43', status: 'in sample',
          test: 'SalMar Norway EBIT/kg within ±NOK 3.4 (T-43)', note: 'T-43-seafood-do-harvest-trading-updates-ssb-s.md',
          href: 'world.html#norway',
          read: series('nor.salmon', (r) => `NOK ${nf(r.last, 2)}/kg <small>${sgn(r.chg_1y)} y/y</small>`) },
        { name: 'SalMar EBIT/kg card', src: 'SSB price with the damped pass-through, guided volume (api.nowcast_latest)',
          lead: 'Q4 operational EBIT/kg for SalMar Norway', status: 'live',
          test: 'Graded on the Q4 report, 16 Feb 2027 (T-54)', href: 'radar.html#report=NO0010310956',
          read: async () => {
            const r = await get('nowcast_latest?ticker=eq.SALM&variant=eq.guided&select=asof_date,period,fiscal_year,segments&limit=1');
            const s = r && r[0] && (r[0].segments || []).find((x) => x.key === 'NO_EBIT_KG'); if (!s) return null;
            return { v: `NOK ${nf(s.value, 1)}/kg <small>${r[0].period} ${r[0].fiscal_year} · ${nf(s.low, 1)}–${nf(s.high, 1)}</small>`, d: r[0].asof_date };
          } },
        { name: 'Harvest trading updates', src: 'SalMar’s and Mowi’s quarterly trading updates (api.report_texts)',
          lead: 'Harvest volume two to three weeks before the report', status: 'in sample',
          test: 'Volume known early; price achievement is T-55', href: 'dossier.html?isin=NO0010310956',
          read: async () => {
            const r = await get('report_texts?isin=in.(NO0010310956,NO0003054108)&doc_kind=eq.update&select=published_at,title&order=published_at.desc&limit=1');
            if (!r || !r[0]) return null; return { v: esc(r[0].title), d: r[0].published_at };
          } },
      ] },
    { id: 'energy', name: 'Energy', glyph: '▲', tickers: 'EQNR · AKRBP · VAR',
      drives: 'Production volume × oil and gas prices.',
      lines: [
        { name: 'Field production, monthly', src: 'Sodir’s monthly production per field',
          lead: 'Quarter volumes per company from its field shares', status: 'not collected',
          test: 'Task T-25', href: null, read: null },
        { name: 'Brent', src: 'ICE Brent front month (World cmd.brent)', lead: 'Realised liquids price', status: 'untested',
          test: 'Context; no nowcast yet', href: 'world.html#commodities',
          read: series('cmd.brent', (r) => `$${nf(r.last, 2)} <small>${sgn(r.chg_1m)} 1m</small>`) },
        { name: 'Power price NO2', src: 'Nord Pool via hvakosterstrommen.no (World pwr.no2)', lead: 'Hydro producers’ and smelters’ power cost',
          status: 'untested', test: 'Context', href: 'world.html#norway',
          read: series('pwr.no2', (r) => `${nf(r.last, 2)} NOK/kWh`) },
      ] },
    { id: 'aluminium', name: 'Aluminium', glyph: '■', tickers: 'NHY',
      drives: 'Metal volume × LME price and premiums − alumina and power.',
      lines: [
        { name: 'Alumina into Norway', src: 'Brazil’s exports and Norway’s imports, monthly (World tr.*)',
          lead: 'Hydro’s Norwegian metal output', status: 'in sample',
          test: 'Level right (1.8–2.2 t/t), timing too lumpy to lead (T-66)', note: 'T-66-alumina-flows-vs-hydro.md',
          href: 'world.html#companies',
          read: series('tr.no.alumina_imp_br', (r) => `${nf(r.last)} kt from Brazil`) },
        { name: 'Ships at the smelters', src: 'Kystverket AIS at Hydro’s quays (api.asset_ship_calls)',
          lead: 'Cargo calls before the monthly trade data', status: 'untested', test: 'Sampled since 16 Dec 2026',
          href: 'world.html#companies',
          read: async () => { const n = await count('asset_ship_calls'); return n == null ? null : { v: `${nf(n)} calls recorded`, d: null }; } },
      ] },
  ];

  const ST = { 'untested': 'st-u', 'in sample': 'st-s', 'live': 'st-l', 'not collected': 'st-n' };
  const ago = (d) => {
    if (!d) return ''; const days = Math.floor((Date.now() - new Date(d)) / 864e5);
    return days <= 0 ? 'today' : days === 1 ? '1 day ago' : `${days} days ago`;
  };

  function render() {
    $('#pbRail').insertAdjacentHTML('afterbegin', BOOKS.map((b) => `<a href="#${b.id}">${b.name}</a>`).join(''));
    const tally = {}; BOOKS.forEach((b) => b.lines.forEach((l) => { tally[l.status] = (tally[l.status] || 0) + 1; }));
    $('#pbTally').innerHTML = Object.keys(ST).map((k) => `<span class="st ${ST[k]}">${k}</span> <b>${tally[k] || 0}</b>`).join(' &nbsp; ');
    $('#pbBooks').innerHTML = BOOKS.map((b) => `
      <section class="book" id="${b.id}">
        <div class="book-h"><h2><span class="g">${b.glyph}</span>${b.name}</h2><span class="tk">${esc(b.tickers)}</span></div>
        <p class="drives"><b>What drives profit:</b> ${esc(b.drives)}</p>
        <div class="obs">
          <div class="ob hd"><span>Observable</span><span>Latest reading</span><span>Date</span><span>Lead it should give</span><span>Test</span><span></span></div>
          ${b.lines.map((l, i) => `
          <div class="ob" id="ob-${b.id}-${i}">
            <span class="nm"><b>${esc(l.name)}</b><small>${esc(l.src)}</small></span>
            <span class="rd num" data-k="v">${l.read ? '<span class="faint">…</span>' : '<span class="faint">nothing to read yet</span>'}</span>
            <span class="dt num" data-k="d"></span>
            <span class="ld">${esc(l.lead)}</span>
            <span class="ts"><span class="st ${ST[l.status]}">${l.status}</span><small>${esc(l.test)}</small></span>
            <span class="go">${l.href ? `<a href="${l.href}" title="Where it is drawn">${esc(l.href.replace(/\.html.*/, ''))} →</a>` : ''}</span>
          </div>`).join('')}
        </div>
      </section>`).join('');
    BOOKS.forEach((b) => b.lines.forEach((l, i) => {
      if (!l.read) return;
      const row = document.getElementById(`ob-${b.id}-${i}`);
      l.read().then((r) => {
        row.querySelector('[data-k=v]').innerHTML = r ? r.v : '<span class="faint">—</span>';
        row.querySelector('[data-k=d]').innerHTML = r && r.d ? `${day(r.d)}<small>${ago(r.d)}</small>` : (r && r.dLabel ? esc(r.dLabel) : '');
      }).catch(() => { row.querySelector('[data-k=v]').innerHTML = '<span class="faint">—</span>'; });
    }));
    $('#pbAsof').textContent = 'read ' + new Date().toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short' });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', render); else render();
})();
