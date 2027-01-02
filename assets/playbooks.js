/* Industry playbooks (ENEXT T-60, 2026-12-19; shared with the dossier since 2026-12-27, T-100): one list per industry in
   focus of every observable we hold, its latest reading and date, the lead it is supposed to give, its test status and a
   link to where it is drawn. Two readers of the same BOOKS:
     playbooks.html   every industry, as tables (renders itself when #pbBooks is on the page)
     dossier.html     "Seen from Outside": PLAYBOOKS.panel(el, { ticker, isin, industry }) shows the company's industry, with
                      the company's own reading where a table has one
   Status words: untested · in sample (tested on history, the result is in the line) · live (a frozen call that the next
   reports grade). Every new intel task adds its line to BOOKS (ENEXT docs/vision.md).

   A line: name, src (what is measured), lead (what it should tell us early), status + test, note = the ENEXT docs/notes file
   behind the test (the repo is private, so not linked), href (where it is drawn), read(ctx) → { v: reading html, d: date } or
   null. ctx is undefined on the playbooks page and { ticker, isin } on a dossier; a line that then returns null is left out.
   only: tickers the line is about (others skip it); page: true = the playbooks page only.
   Data: api.world_snapshot (latest per World series), api.bank_*, api.shipping_guidance, api.world_chokepoint_snapshot,
   api.world_gas_no_month, api.report_texts, api.nowcast_latest, api.model_latest, api.airline_month, api.natpool_key,
   data/shipping/q4-2026-nowcast.json. Each line fetches on its own, so one failing table blanks one line, not the page. */
(() => {
  'use strict';
  const API = 'https://api.slensvik.com';
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const enc = encodeURIComponent;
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
    : (+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp }).replace('-', '−');
  const sgn = (v, dp = 1, u = ' %') => (v == null || isNaN(v)) ? '—' : (+v > 0 ? '+' : +v < 0 ? '−' : '±') + Math.abs(+v).toFixed(dp) + u;
  const day = (d) => d ? String(d).slice(0, 10) : '—';
  const monthName = (d) => new Date(String(d).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { month: 'long', timeZone: 'UTC' });

  // the World series we quote, fetched in one request
  const SERIES = ['cr.no.bankrupt', 'cr.no.brreg_konkurs_mtd', 'cr.no.brreg_konkurs_mtd_yoy', 'cr.no.frn_senior_new', 'cr.no.frn_covered_new',
    'db.kred.fv_to_book', 'db.b2i.erc', 'db.acr.invested', 'nor.salmon', 'sh.bwet', 'cmd.brent', 'cmd.ttf', 'pwr.no2', 'cmd.lme_al3m', 'cmd.alprem_eu',
    'tr.no.alumina_imp_br', 'tr.no.alu_exp_total', 'prod.no.ncs', 'prod.no.eqnr', 'prod.no.akrbp', 'prod.no.var', 'prod.no.okea', 'prod.no.dno'];
  let SNAP = null;
  const snap = () => SNAP || (SNAP = get(`world_snapshot?series_id=in.(${SERIES.join(',')})&select=series_id,last_date,last,chg_1m,chg_1y`)
    .then((rs) => Object.fromEntries((rs || []).map((r) => [r.series_id, r]))));
  const series = (id, fmt) => async () => {
    const r = (await snap())[id]; return r ? { v: fmt(r), d: r.last_date } : null;
  };
  let FROZEN = null;
  const frozen = () => FROZEN || (FROZEN = fetch('data/shipping/q4-2026-nowcast.json?v=20261216').then((r) => r.ok ? r.json() : null).catch(() => null));
  let MODELS = null;
  const models = () => MODELS || (MODELS = get('model_latest?variant=eq.guided&select=ticker,variant,asof_date,years').then((r) => r || []));

  // what the watch says right now (api.world_cases, ENEXT docs/watch.md): the engine's own sentence
  let CASES = null;
  const cases = () => CASES || (CASES = get('world_cases?select=ticker,kind,seen,facts,at,updated_at&order=rank.desc').then((r) => r || []));
  const caseLine = (kind, has) => async (ctx) => { const c = (await cases()).find((x) => x.kind === kind && (!ctx || x.ticker === ctx.ticker) && (!has || has.test(x.seen))); return c ? { v: esc((c.facts || {}).short || c.seen), d: c.at || c.updated_at } : null; };

  // "EPS 6.84 against 6.72": a company's next frozen quarter from its nowcast card
  const nowcast = (variant) => async (ctx) => {
    if (!ctx) return null;
    const r = await get(`nowcast_latest?ticker=eq.${enc(ctx.ticker)}&variant=eq.${variant}&eps_mid=not.is.null&select=period,fiscal_year,eps_mid,consensus_eps,surprise_pct,asof_date&order=fiscal_year.asc,period.asc`);
    const today = new Date().toISOString().slice(0, 10);
    const x = (r || []).filter((q) => day(q.asof_date) >= new Date(Date.now() - 4 * 864e5).toISOString().slice(0, 10))[0] || (r || []).slice(-1)[0];
    if (!x) return null;
    return { v: `${nf(x.eps_mid, 2)} NOK <small>${esc(x.period)} ${x.fiscal_year}${x.consensus_eps != null ? ` · consensus ${nf(x.consensus_eps, 2)} · ${sgn(x.surprise_pct)}` : ''}</small>`, d: x.asof_date || today };
  };
  // the companies of a book whose model covers next year, each against consensus
  const modelLine = (tickers) => async () => {
    const m = (await models()).filter((x) => tickers.includes(x.ticker)); if (!m.length) return null;
    const g = m.map((x) => { const y = (x.years || []).slice(-1)[0] || {}; return { t: x.ticker, fy: y.fy, g: y.consensus_eps > 0 ? (y.eps / y.consensus_eps - 1) * 100 : null }; }).filter((x) => x.g != null);
    if (!g.length) return null;
    return { v: `${g.slice(0, 4).map((x) => `${esc(x.t)} ${sgn(x.g, 0)}`).join(' · ')} <small>FY${g[0].fy} EPS against consensus</small>`, d: m[0].asof_date };
  };

  // what each division has to deliver in the next report, from the companies' own tables (api.report_lines, ENEXT docs/lines.md)
  let LINES = null;
  const lineRows = () => LINES || (LINES = get('report_lines_latest?select=ticker,report_date,asof_date,fiscal_year,ccy,lines,book&order=report_date.asc').then((r) => r || []));
  const byDivision = (only) => ({ name: 'The next report, division by division', src: 'The companies’ own tables, read from their PDFs on report day (api.report_lines)', only,
    lead: 'Which division has to deliver for the forecast to come true', status: 'live',
    test: '128 past results: 22 % off in the typical case, against 27 % for the same quarter last year; graded on Q4 2026 (T-126)', href: 'dossier.html?isin=NO0013536151#secExpect',
    read: async (ctx) => {
      const R = (await lineRows()).filter((x) => (ctx ? x.ticker === ctx.ticker : only.includes(x.ticker))); if (!R.length) return null; const x = R[0];
      if (!ctx) return { v: `${R.map((r) => esc(r.ticker)).join(', ')} <small>first out: ${esc(x.ticker)}, ${day(x.report_date)}</small>`, d: x.asof_date };
      const m = x.lines.filter((l) => l.ly != null).sort((a, b) => Math.abs(b.v - b.ly) - Math.abs(a.v - a.ly))[0]; if (!m) return null;
      return { v: `${esc(m.name)}: ${esc(x.ccy)} ${nf(m.v)} m <small>${nf(m.ly)} a year ago; the division that moves most</small>`, d: x.asof_date };
    } });

  const TANKERS = ['FRO', 'OET', 'HAFNI', 'CMBTO', 'BWLPG'];
  const PETRO = ['EQNR', 'AKRBP', 'VAR', 'OKEA', 'DNO'];

  /* ── the playbooks ─────────────────────────────────────────────────────────────────────────────────────────────── */
  const BOOKS = [
    { id: 'banks', name: 'Banks', glyph: '◧', tickers: 'DNB · SB1 banks · SPOL · MING · INSTA · KRAB · Nordic consumer lenders',
      match: (c) => /^Banks/.test(c.industry || '') || ['B2I', 'ACR'].includes(c.ticker),
      drives: 'Net interest income (rates × repricing lag), credit losses, funding cost, bad-loan sales.',
      lines: [
        { name: 'Bank EPS nowcast', src: 'Our quarter cards: interest income from the policy rate with the repricing lag, fees, losses (api.nowcast_latest)',
          lead: 'EPS against consensus before the report', status: 'live',
          test: 'Q4 2026 is graded on the reports, both timings (T-36)', href: 'banks.html#banks',
          read: async (ctx) => {
            if (ctx) return nowcast('guided')(ctx);
            const r = await get('nowcast_latest?variant=eq.guided&surprise_pct=not.is.null&select=ticker,asof_date,surprise_pct,segments&limit=200');
            const b = (r || []).filter((x) => (x.segments || []).some((s) => s.key === 'NII'));
            if (!b.length) return null; const s = b.map((x) => +x.surprise_pct).sort((a, z) => a - z);
            return { v: `${new Set(b.map((x) => x.ticker)).size} banks <small>median ${sgn(s[Math.floor(s.length / 2)])} against consensus</small>`, d: b[0].asof_date };
          } },
        { name: 'The stock market in the quarter', src: 'Euro Stoxx 50 since the quarter began (eq.sx5e)',
          lead: 'Whether banks beat: savings banks own shares, and the estimates for small banks don’t follow them', status: 'live',
          test: '1,084 bank reports since 2010: 46 % beat after the worst fifth of quarters, 58–71 % after the others; in the report forecast, graded on Q4 2026 (T-109)', href: 'banks.html#results',
          read: async () => { const q = new Date(), from = new Date(Date.UTC(q.getUTCFullYear(), Math.floor(q.getUTCMonth() / 3) * 3 - 0, 1) - 6 * 864e5).toISOString().slice(0, 10), r = await get(`rpc/world_history?ids=%7Beq.sx5e%7D&since=${from}`), h = r && r[0]; if (!h || h.vals.length < 2) return null; const first = `${q.getUTCFullYear()}-${String(Math.floor(q.getUTCMonth() / 3) * 3 + 1).padStart(2, '0')}-01`; let k = 0; h.dates.forEach((d, i) => { if (d < first) k = i; }); const n = h.vals.length - 1; return { v: `${sgn((h.vals[n] / h.vals[k] - 1) * 100)} <small>in the quarter so far</small>`, d: h.dates[n] }; } },
        { name: 'Employees, month by month', src: 'The business register’s own count per legal entity (api.headcount, since December 2026)',
          lead: 'Costs, and who replaces staff with AI: monthly, where the reports give a number a quarter or none (DNB)', status: 'untested',
          test: 'The register shows only today’s number, so the history starts now', href: 'banks.html#long',
          read: async (ctx) => { const r = await get(`headcount?select=isin,month,employees${ctx ? `&isin=eq.${ctx.isin}` : ''}&order=month.desc&limit=400`); if (!r || !r.length) return null; const m = r[0].month, a = r.filter((x) => x.month === m); return { v: ctx ? `${a[0].employees.toLocaleString('en-GB')} <small>employees</small>` : `${a.length} companies <small>counted this month</small>`, d: m }; } },
        { name: 'Rate notices', src: 'The banks’ own NewsWeb rate-change notices (api.bank_rate_notices)',
          lead: 'Next quarter’s interest income: a change reaches existing loans about 67 days later', status: 'live',
          test: 'Pass-through 0.95–1.06× in every bank (T-22); the bank cards use the lag, graded on Q4 2026 (T-36)',
          note: 'T-36-bank-nowcast-repricing-dates.md', href: 'banks.html#pricing',
          read: async (ctx) => {
            const r = await get(`bank_rate_notices?${ctx ? `ticker=eq.${enc(ctx.ticker)}&` : ''}select=ticker,product,change_bp,effective_existing,published_at&order=published_at.desc&limit=1`);
            if (!r || !r[0]) return null; const x = r[0];
            return { v: `${ctx ? '' : esc(x.ticker) + ' '}${esc(x.product)} ${sgn(x.change_bp, 0, ' bp')}${ctx && x.effective_existing ? ` <small>existing loans from ${day(x.effective_existing)}</small>` : ''}`, d: x.published_at };
          } },
        { name: 'Posted prices', src: 'Finansportalen’s posted loan and deposit rates, daily (api.bank_pricing_changes)',
          lead: 'Who moves first and by how much, before the notice or the report', status: 'untested',
          test: 'The record began 29 Oct 2026, too short to test', href: 'banks.html#pricing',
          read: async (ctx) => {
            const f = ctx ? `ticker=eq.${enc(ctx.ticker)}&` : '';
            const r = await get(`bank_pricing_changes?${f}select=obs_date,ticker,kind,change&order=obs_date.desc&limit=1`);
            if (!r || !r[0]) return null; const x = r[0];
            const n = await count(`bank_pricing_changes?${f}obs_date=gte.${new Date(Date.now() - 30 * 864e5).toISOString().slice(0, 10)}`);
            return { v: `${nf(n)} change${n === 1 ? '' : 's'} in 30 days <small>last${ctx ? '' : ' ' + esc(x.ticker)} ${esc(x.kind)} ${sgn(x.change, 2, ' pp')}</small>`, d: x.obs_date };
          } },
        { name: 'Credit-stress ladder', src: 'SSB, Finanstilsynet, Norges Bank’s lending survey, the debt register (World source credit)',
          lead: 'Stress climbing from households to firms before banks book it', status: 'in sample',
          test: 'No lead on the listed banks’ own losses (T-32): context', note: 'T-32-credit-losses-do-the-new-series-lead-the.md',
          href: 'banks.html#ladder',
          read: series('cr.no.bankrupt', (r) => `${nf(r.last)} bankruptcies <small>SSB month · ${sgn(r.chg_1y)} y/y</small>`) },
        { name: 'Bankruptcies, daily', src: 'Brønnøysund’s register, by the date the court opened the case (World source brreg)',
          lead: 'SSB’s monthly count 8–11 days early', status: 'in sample',
          test: 'Matches SSB within 0–3 % in 11 of 12 months (T-42)', note: 'T-42-brreg-insolvency.md',
          href: 'banks.html#ladder',
          read: async () => {
            const s = await snap(), m = s['cr.no.brreg_konkurs_mtd'], y = s['cr.no.brreg_konkurs_mtd_yoy']; if (!m) return null;
            return { v: `${nf(m.last)} so far this month <small>${y ? sgn(y.last) + ' vs last year' : ''}</small>`, d: m.last_date };
          } },
        { name: 'Funding gauge', src: 'What Norwegian banks pay over 3-month NIBOR on new bonds, median of the month (ESMA FIRDS)',
          lead: 'Funding cost before it shows in the margin', status: 'in sample',
          test: 'Went from 50 to 112 bp in 2021–23, but no margin squeeze followed (T-44)', note: 'T-44-bank-funding-frn-spreads-at-issue-from-e.md',
          href: 'banks.html#ladder',
          read: async () => {
            const s = await snap(), a = s['cr.no.frn_senior_new'], b = s['cr.no.frn_covered_new']; if (!a) return null;
            return { v: `${nf(a.last)} bp senior <small>${b ? `${nf(b.last)} bp covered · ` : ''}${sgn(a.chg_1y, 0, ' bp')} in a year</small>`, d: a.last_date };
          } },
        { name: 'Bad-loan sales', src: 'Stage 3 down over 10 % in a quarter with the allowance down, from the reports (api.bank_npl_sale)', page: true,
          lead: 'A sale flatters the quarter’s stage 3 and books a one-off; debt buyers’ purchases follow', status: 'in sample',
          test: '6 of 6 flags in 2024Q1–2026Q3 were real sales (T-51)', note: 'T-51-banks-npl-sale-flag.md',
          href: 'banks.html#banks',
          read: async () => {
            const r = await get('bank_npl_sale?npl_sale=is.true&select=name,period,implied_sold,currency&order=period.desc&limit=3');
            if (!r || !r.length) return null; const p = r[0].period;
            const same = r.filter((x) => x.period === p);
            return { v: `${p}: ${same.map((x) => `${esc(x.name)} ≈${nf(x.implied_sold)} ${esc(x.currency)}m`).join(' · ')}`, d: null, dLabel: p };
          } },
        { name: 'Debt buyers’ quarters', src: 'Kredinor, B2 Impact, Axactor, ACR from their own reports (World db.*)', only: ['B2I', 'ACR'],
          lead: 'What the banks’ bad loans fetch: invested, expected collections, fair value to book', status: 'untested',
          test: 'Series since 2024Q1 (T-52)', note: 'T-52-debt-buyers-series.md', href: 'world.html#matrix',
          read: async (ctx) => {
            const s = await snap(), b = s['db.b2i.erc'], a = s['db.acr.invested'], k = s['db.kred.fv_to_book'];
            if (ctx && ctx.ticker === 'B2I') return b ? { v: `${nf(b.last)} <small>expected remaining collections, as reported</small>`, d: b.last_date } : null;
            if (ctx && ctx.ticker === 'ACR') return a ? { v: `${nf(a.last)} <small>invested in the quarter, as reported</small>`, d: a.last_date } : null;
            return k ? { v: `Kredinor fair value / book ${nf(k.last, 3)}`, d: k.last_date } : null;
          } },
        { name: 'Sector flags from the early reporters', src: 'Early reporters’ credit losses → the late reporters’ (frozen before each season)', page: true,
          lead: 'The sector’s direction of losses a few weeks early', status: 'live',
          test: 'Right on direction, not on single banks (T-41); Q4 2026 frozen before 30 Jan (T-50)',
          note: 'T-41-banks-do-early-reporters-credit-losses-p.md', href: 'banks.html#sectors',
          read: async () => {
            const n = await count('bank_sector_flags'); if (!n) return { v: '<span class="faint">freezes as the Q4 reports land</span>', d: null };
            return { v: `${nf(n)} flags frozen`, d: null };
          } },
      ] },
    { id: 'shipping', name: 'Shipping', glyph: '⚓', tickers: 'FRO · OET · HAFNI · BWLPG · HAUTO',
      match: (c) => c.industry === 'Marine Shipping' || TANKERS.includes(c.ticker),
      drives: 'Daily earnings per ship × days, fleet utilisation, routes and distance (chokepoints).',
      lines: [
        byDivision(['HAUTO', 'WAWI']),
        { name: 'Booked so far', src: 'The share of next quarter’s days already booked and the rate, from each results release (api.shipping_guidance)',
          only: ['FRO', 'OET', 'HAFNI', 'BWLPG'],
          lead: 'The quarter’s daily earnings, weeks before it ends', status: 'in sample',
          test: 'Booked × past actual ÷ booked cuts Frontline’s error from 18 to 5.7 % (T-40)', note: 'T-40-booked-so-far-tce-nowcast.md',
          href: 'world.html#warTankers',
          read: async (ctx) => {
            const r = await get(`shipping_guidance?${ctx ? `ticker=eq.${enc(ctx.ticker)}&` : ''}booked_pct=not.is.null&select=ticker,segment,guided_q,booked_pct,booked_rate,report_date&order=report_date.desc&limit=4`);
            if (!r || !r[0]) return null; const same = ctx ? r.filter((x) => x.report_date === r[0].report_date) : [r[0]];
            return { v: same.map((x) => `${ctx ? '' : esc(x.ticker) + ' '}${esc(x.segment)} ${nf(x.booked_pct * 100)} % at $${nf(x.booked_rate)}`).join(' · ') + ` <small>${esc(r[0].guided_q)}, a day</small>`, d: r[0].report_date };
          } },
        { name: 'Q4 2026 nowcast, frozen', src: 'Booked rate, the usual haircut and the freight index for the unbooked days, frozen 15 Dec',
          only: ['FRO', 'OET', 'HAFNI', 'BWLPG'],
          lead: 'Spot earnings per ship and day, per class', status: 'live',
          test: 'Graded on the Q4 releases, OET 17 Feb to FRO 26 Feb 2027 (T-76)', href: 'world.html#warTankers',
          read: async (ctx) => {
            const f = await frozen(); if (!f) return null;
            const own = ctx ? (f.nowcast || []).filter((x) => x.ticker === ctx.ticker) : [];
            if (ctx) return own.length ? { v: own.map((x) => `${esc(x.segment)} $${nf(x.primary)}`).join(' · ') + ' <small>a day</small>', d: f.frozen_at } : null;
            const n = (f.nowcast || []).find((x) => x.ticker === 'FRO') || f.nowcast[0];
            return { v: `${f.nowcast.length} classes · ${esc(n.ticker)} ${esc(n.segment)} $${nf(n.primary)} <small>a day</small>`, d: f.frozen_at };
          } },
        { name: 'Höegh’s monthly update', src: 'Volume and rate every month on NewsWeb (api.report_texts)', only: ['HAUTO'],
          lead: 'The quarter’s gross revenue, two to seven weeks before the report', status: 'in sample',
          test: 'Gross revenue within 0.7 %, but it does not predict EBITDA (T-75); Q4 frozen at 400 MUSD', note: 'T-75-car-carriers-h-egh-s-monthly-volume-net-.md',
          href: 'dossier.html?isin=NO0011082075',
          read: async () => {
            const r = await get('report_texts?isin=eq.NO0011082075&doc_kind=eq.update&select=published_at,title&order=published_at.desc&limit=1');
            return r && r[0] ? { v: esc(r[0].title.replace(/^.*?-\s*/, '')), d: r[0].published_at } : null;
          } },
        { name: 'Chokepoint transits', src: 'IMF PortWatch’s daily transits, 7-day average against last year (api.world_chokepoint_snapshot)',
          lead: 'Rerouting adds miles; a closed strait tightens the fleet', status: 'untested',
          test: 'Not tested against earnings yet (T-79 starts with the Gulf)', note: 'T-21-shipping-an-osint-playbook-for-tanker-an.md',
          href: 'world.html#warStraits',
          read: async () => {
            const r = await get('world_chokepoint_snapshot?select=name,latest_date,status,tanker_vs_ly');
            if (!r || !r.length) return null; const off = r.filter((x) => x.status && x.status !== 'normal');
            const d = r.map((x) => x.latest_date).sort().pop();
            return { v: `${r.length - off.length} of ${r.length} normal${off.length ? ' <small>not: ' + off.slice(0, 4).map((x) => esc(x.name.replace(/ Strait$/, ''))).join(', ') + '</small>' : ''}`, d };
          } },
        { name: 'Tanker freight index', src: 'The BWET fund, which holds tanker freight futures, daily (World sh.bwet)', only: TANKERS,
          lead: 'The rate on the days not booked yet', status: 'in sample',
          test: 'Scales the unbooked share in the Q4 nowcast (T-40)', href: 'world.html#commodities',
          read: series('sh.bwet', (r) => `${nf(r.last, 0)} <small>${sgn(r.chg_1m)} in a month</small>`) },
        { name: 'Oil exports from the Atlantic side', src: 'Tonnes by tanker out of 33 ports in the US, Brazil, Guyana and West Africa (IMF PortWatch, World port.oil_atlantic)', only: ['FRO', 'OET', 'HAFNI', 'CMBTO'],
          lead: 'Long voyages tie up ships: tanker shares over the next four weeks', status: 'in sample', test: 'On trial: +3.9 % between strong and weak months since 2019 (t 2.0), one of fifteen tried; read 16 March 2027 (T-120)', href: 'world.html', read: caseLine('lead') },
        { name: 'Car exports from Asia', src: 'Tonnes by car carrier out of 18 ports in Japan, Korea and China (IMF PortWatch, World port.cars_asia)', only: ['WAWI', 'HAUTO'],
          lead: 'Fuller ships: car-carrier shares over the next four weeks', status: 'in sample', test: 'On trial: +6.0 % between strong and weak months since 2019 (t 1.8); read 16 March 2027 (T-120)', href: 'world.html', read: caseLine('lead') },
        { name: 'Company models', src: 'Fleet × days × rate, quarter by quarter to the end of next year (api.model_latest)', page: true,
          lead: 'Next year’s EPS against consensus, and a value at average rates', status: 'live', test: 'First graded on the Q4 reports in February (T-87, T-92)',
          href: 'radar.html#models', read: modelLine(['FRO', 'OET', 'HAFNI']) },
        { name: 'Ships in Norwegian waters', src: 'Kystverket’s AIS; each ship tied to its listed owner, each stay logged with how deep it lay coming and going (api.ship_watch, api.ship_calls)', page: true,
          lead: 'Port calls, and whether a ship loaded or emptied', status: 'untested',
          test: 'Sampled since 16 Dec 2026', href: 'world.html#companies',
          read: async () => { const n = await count('ships_now'); return n == null ? null : { v: `${nf(n)} ships now`, d: new Date().toISOString() }; } },
      ] },
    { id: 'seafood', name: 'Seafood', glyph: '◆', tickers: 'SALM · MOWI · LSG · GSF',
      match: (c) => ['SALM', 'MOWI', 'LSG', 'GSF', 'BAKKA', 'AUSS', 'MAS', 'NRS'].includes(c.ticker),
      drives: 'Achieved salmon price × harvest volume − cost per kg.',
      lines: [
        { name: 'Salmon export price', src: 'SSB’s weekly export price, fresh salmon, NOK/kg (World nor.salmon)',
          lead: 'The quarter’s price, damped: NOK 1 on SSB moves EBIT/kg by NOK 0.36–0.43', status: 'in sample',
          test: 'SalMar Norway’s EBIT/kg within ±NOK 3.4 (T-43)', note: 'T-43-seafood-do-harvest-trading-updates-ssb-s.md',
          href: 'world.html#norway',
          read: series('nor.salmon', (r) => `NOK ${nf(r.last, 2)}/kg <small>${sgn(r.chg_1y)} y/y</small>`) },
        { name: 'SalMar’s EBIT per kilo', src: 'SSB’s price with the damped pass-through, guided volume (api.nowcast_latest)', only: ['SALM'],
          lead: 'Operating profit per kilo for SalMar Norway', status: 'live',
          test: 'Graded on the Q4 report, 16 Feb 2027 (T-54)', href: 'radar.html#report=NO0010310956',
          read: async () => {
            const r = await get('nowcast_latest?ticker=eq.SALM&variant=eq.guided&select=asof_date,period,fiscal_year,segments&limit=1');
            const s = r && r[0] && (r[0].segments || []).find((x) => x.key === 'NO_EBIT_KG'); if (!s) return null;
            return { v: `NOK ${nf(s.value, 1)}/kg <small>${r[0].period} ${r[0].fiscal_year} · ${nf(s.low, 1)}–${nf(s.high, 1)}</small>`, d: r[0].asof_date };
          } },
        { name: 'Harvest trading updates', src: 'The quarterly volume notices on NewsWeb (api.report_texts)',
          lead: 'Harvest volume two to three weeks before the report', status: 'in sample',
          test: 'Volume is known early; price achievement adds nothing to the export price (T-55)', note: 'T-55-seafood-price-achievement-from-salmar-s-.md', href: 'dossier.html?isin=NO0010310956',
          read: async (ctx) => {
            const r = await get(`report_texts?isin=${ctx ? 'eq.' + enc(ctx.isin) : 'in.(NO0010310956,NO0003054108)'}&doc_kind=eq.update&select=published_at,title&order=published_at.desc&limit=1`);
            return r && r[0] ? { v: esc(r[0].title), d: r[0].published_at } : null;
          } },
        { name: 'The price against last year’s season', src: 'SSB’s weekly export price, four weeks against the same weeks last year (World nor.salmon)', only: ['MOWI', 'SALM', 'LSG', 'GSF', 'BAKKA', 'AUSS'],
          lead: 'Salmon shares over the next four weeks', status: 'in sample', test: 'On trial: +2.9 % since 2011 (t 2.4), mostly before 2018; read 16 March 2027 (T-120)', href: 'world.html', read: caseLine('lead') },
        { name: 'Well-boats at the farms', src: 'Kystverket’s AIS: the boats that fetch the fish, farm by farm (api.ship_calls)', only: ['MOWI', 'SALM', 'LSG', 'GSF'],
          lead: 'The harvest, weeks before the trading update', status: 'untested', test: 'Counted since 27 Dec 2026; a quarter is needed first (T-121)', href: 'world.html', read: caseLine('harvest') },
        { name: 'Company models', src: 'Volume by region, price, contract share, cost per kilo (api.model_latest)', page: true,
          lead: 'Next year’s EPS against consensus', status: 'live', test: 'First graded on the Q4 reports in February (T-86)',
          href: 'radar.html#models', read: modelLine(['SALM', 'MOWI']) },
      ] },
    { id: 'energy', name: 'Energy', glyph: '▲', tickers: 'EQNR · AKRBP · VAR · OKEA · DNO · BORR',
      match: (c) => PETRO.includes(c.ticker) || c.ticker === 'BORR',
      drives: 'Production × oil and gas prices − cost per barrel; for the rigs, days on contract.',
      lines: [
        { name: 'Production in Norway', src: 'Sodir’s monthly production per field × each company’s licence share (World prod.no.*)', only: PETRO,
          lead: 'The quarter’s volume, month by month', status: 'in sample',
          test: 'Within 0.2–2.5 % of the reported quarter; no edge on report day (T-25)', note: 'T-25-sodir-production.md', href: 'world.html#matrix',
          read: async (ctx) => {
            const r = (await snap())['prod.no.' + (ctx ? ctx.ticker.toLowerCase() : 'ncs')]; if (!r) return null;
            return { v: `${nf(r.last)} <small>thousand barrels a day${ctx ? '' : ', the whole shelf'} · ${sgn(r.chg_1y)} y/y</small>`, d: r.last_date };
          } },
        { name: 'What is left in the ground', src: 'Sodir’s remaining reserves per field at each year’s end × today’s licence shares (api.oil_reserves)', only: PETRO,
          lead: 'Years: how long the company can go on without finding or buying more', status: 'live',
          test: 'Not a signal for a report: it goes into the long game, where barrels not replaced are taken off what a buyer earns (T-111)', note: 'long-game.md', href: 'dossier.html?isin=NO0010345853',
          read: async (ctx) => {
            const R = await get('oil_reserves?select=ticker,years,replaced,reserves_year&order=years.desc'); if (!R || !R.length) return null; const r = ctx ? R.find((x) => x.ticker === ctx.ticker) : null; if (ctx && !r) return null;
            return r ? { v: `${nf(r.years, 1)} years <small>left at today’s pace · ${nf(r.replaced)} % of five years’ production replaced</small>`, d: `${r.reserves_year}-12-31` } : { v: `${R.slice(0, 3).map((x) => `${x.ticker} ${nf(x.years, 1)}`).join(' · ')} <small>years left at today’s pace</small>`, d: `${R[0].reserves_year}-12-31` };
          } },
        { name: 'Gas to Europe, daily', src: 'ENTSOG’s physical flows at six landing points, scaled to all of Norway (api.world_gas_no_month)', only: PETRO,
          lead: 'The month’s gas three weeks before Sodir', status: 'in sample',
          test: 'Same direction as Sodir in 13 of 14 quarters; no edge on report day (T-78)', note: 'T-78-energy-norway-s-daily-gas-exports-from-e.md', href: 'world.html#gasPanel',
          read: async () => {
            const r = await get('world_gas_no_month?order=month.desc&limit=2'); if (!r || !r[0]) return null;
            const d = r[1] ? (r[0].entsog_mcm_d / r[1].entsog_mcm_d - 1) * 100 : null;
            return { v: `${nf(r[0].est_norway_mcm_d)} <small>million Sm³ a day in ${monthName(r[0].month)}${d != null ? ` · ${sgn(d, 0)} on ${monthName(r[1].month)}` : ''}</small>`, d: r[0].last_day };
          } },
        { name: 'Brent', src: 'The front month (World cmd.brent)', lead: 'The oil price in the models', status: 'live', only: PETRO,
          test: 'Drives the Aker BP, Vår and OKEA models, graded on the Q4 reports (T-89)', href: 'world.html#commodities',
          read: series('cmd.brent', (r) => `$${nf(r.last, 2)} <small>${sgn(r.chg_1m)} in a month</small>`) },
        { name: 'TTF gas', src: 'The Dutch front month, €/MWh (World cmd.ttf)', lead: 'The gas price in the models', status: 'live', only: PETRO,
          test: 'Same models, same reports (T-89)', href: 'world.html#commodities',
          read: series('cmd.ttf', (r) => `€${nf(r.last, 2)} <small>${sgn(r.chg_1m)} in a month</small>`) },
        { name: 'Plant outages', src: 'Nord Pool’s open outage messages for Kollsnes, Nyhamna, Kårstø, Troll A and Johan Sverdrup (api.plant_outages)', only: ['EQNR'],
          lead: 'Gas held back, minutes after it happens', status: 'in sample', test: '333 unplanned stops since 2013, half over within seven hours: worth øre a share (docs/watch.md)', href: 'world.html', read: caseLine('outage') },
        { name: 'Exploration wells', src: 'Sodir’s wells and licences, and the rig’s own signal (api.wells)', only: PETRO,
          lead: 'A rig that leaves its well: the result is days away', status: 'in sample', test: '791 owner-wells since 2010: neither a find nor a dry hole moved the shares beyond chance', href: 'world.html', read: caseLine('well') },
        { name: 'Tyra’s gas, every day', src: 'Energinet’s flow from the field into Denmark (World gas.dk.tyra)', only: ['BNOR'],
          lead: 'What BlueNord has to sell, before its report', status: 'in sample', test: 'No lead on the share in 102 weeks; it gives the volume', href: 'world.html', read: caseLine('gas') },
        { name: 'Flares in Kurdistan', src: 'Heat NASA’s satellites see at Peshkabir every night (api.site_heat)', only: ['DNO'],
          lead: 'A field that stops goes dark', status: 'untested', test: 'Counted since 20 Dec 2026', href: 'world.html', read: caseLine('heat') },
        { name: 'Company models', src: 'Production, prices, cost per barrel, tax (api.model_latest)', page: true,
          lead: 'Next year’s EPS and dividend against consensus', status: 'live', test: 'First graded on the Q4 reports in February (T-89)',
          href: 'radar.html#models', read: modelLine(['EQNR', 'AKRBP', 'VAR', 'OKEA']) },
        { name: 'Borr’s rigs', src: 'Every rig’s contract from its fleet status reports on NewsWeb (api.company_assets)', only: ['BORR'],
          lead: 'Days on contract before the quarter’s revenue', status: 'untested', test: 'From the Q3 2026 fleet report (T-73)',
          href: 'world.html#companies',
          read: async () => {
            const r = await get('company_assets?ticker=eq.BORR&kind=eq.rig&select=ids'); if (!r || !r.length) return null;
            const work = r.filter((x) => /^operating/i.test((x.ids || {}).status || '')).length, idle = r.filter((x) => /stack/i.test((x.ids || {}).status || '')).length;
            return { v: `${work} of ${r.length} rigs working <small>${idle} stacked</small>`, d: (r[0].ids || {}).report_date };
          } },
      ] },
    { id: 'contractors', name: 'Defence and contractors', glyph: '⬢', tickers: 'KOG · KMAR · SUBC · AKSO · VEI · AFG · DOFG · NRC',
      match: (c) => /^(Aerospace & Defense|Engineering & Construction|Oil & Gas Equipment & Services)$/.test(c.industry || ''),
      drives: 'Orders won, how fast they are delivered, and the margin they were won at.',
      lines: [
        { name: 'When the order book is due', src: 'Kongsberg’s own table of what is to be delivered when, read from each report (api.report_lines)', only: ['KOG'],
          lead: 'Next year’s revenue, division by division', status: 'in sample',
          test: 'Fourth quarters 2020–25: defence delivered 0.97 to 1.17 times what was due. A whole year ahead: 1.25 to 1.5 times', href: 'dossier.html?isin=NO0013536151#secLong',
          read: async () => {
            const x = (await lineRows()).find((r) => r.ticker === 'KOG' && r.book); if (!x) return null; const b = x.book;
            return { v: `NOK ${nf(b.now[1] / 1000, 1)} bn <small>due in ${esc(b.heads[1])}; a year ago ${nf(b.before[1] / 1000, 1)} was due the year after</small>`, d: null, dLabel: b.asof };
          } },
        { name: 'Contracts won', src: 'Every award announced on NewsWeb, with its value where one is given (api.contract_awards, since 2019)',
          lead: 'Orders, months or years before they are revenue', status: 'in sample', test: 'Says nothing about the next report: rank −0.08 over 266 reports (T-110). Shown as a fact, in no forecast', href: 'dossier.html?isin=NO0013536151#secLong',
          read: async (ctx) => {
            if (ctx) {
              const r = await get(`long_view_latest?isin=eq.${enc(ctx.isin)}&select=a:facts->awards`), a = r && r[0] && r[0].a; if (!a || !a.n) return null;
              return { v: a.mnok ? `NOK ${nf(a.mnok / 1000, 1)} bn <small>in twelve months${a.before_mnok ? `, ${nf(a.before_mnok / 1000, 1)} bn the year before` : ''}</small>` : `${a.n} awards <small>in twelve months, none with a value</small>`, d: a.to };
            }
            const r = await get(`contract_awards?select=value_nok,published_at&dup_of=is.null&kind=in.(contract,extension)&published_on=gte.${new Date(Date.now() - 30 * 864e5).toISOString().slice(0, 10)}&order=published_at.desc`); if (!r || !r.length) return null;
            return { v: `${r.length} in 30 days <small>NOK ${nf(r.reduce((s, x) => s + (+x.value_nok || 0), 0) / 1e9, 1)} bn where a value is given</small>`, d: r[0].published_at };
          } },
        byDivision(['KOG', 'KMAR', 'AFG']),
      ] },
    { id: 'aluminium', name: 'Aluminium', glyph: '■', tickers: 'NHY',
      match: (c) => c.ticker === 'NHY',
      drives: 'Metal volume × LME price and premiums − alumina, carbon and power.',
      lines: [
        { name: 'Hydro nowcast', src: 'The company’s own sensitivities on daily prices (api.nowcast_latest)',
          lead: 'EPS against consensus before the report', status: 'live',
          test: 'Called Q3 2026: 2.30 against consensus 2.41, actual 2.28. Closer than consensus in 2 of 7 past quarters: no proven edge', href: 'radar.html#report=NO0005052605',
          read: (ctx) => nowcast('guided')(ctx || { ticker: 'NHY' }) },
        { name: 'Aluminium price', src: 'LME three-month (World cmd.lme_al3m)', lead: 'The largest driver of next year’s profit', status: 'live',
          test: 'In the nowcast and the model; most of the 2027 gap to consensus is this price at spot (T-94)', note: 'T-94-hydro-s-model-sits-39-under-consensus-fo.md', href: 'world.html#commodities',
          read: series('cmd.lme_al3m', (r) => `$${nf(r.last)}/t <small>${sgn(r.chg_1m)} in a month</small>`) },
        { name: 'European premium', src: 'Duty-paid premium, futures (World cmd.alprem_eu)', lead: 'What Hydro is paid on top of the LME price', status: 'live',
          test: 'In the nowcast and the model (T-94)', href: 'world.html#commodities',
          read: series('cmd.alprem_eu', (r) => `$${nf(r.last)}/t <small>${sgn(r.chg_1m)} in a month</small>`) },
        { name: 'Aluminium out of Norway', src: 'Exports of unwrought aluminium, monthly (SSB, World tr.no.alu_exp_total)',
          lead: 'Metal volumes before the report', status: 'in sample', test: 'No lead on Hydro’s reported volumes (T-71)', note: 'T-71-aluminium-exports-vs-hydro.md',
          href: 'world.html#companies', read: series('tr.no.alu_exp_total', (r) => `${nf(r.last)} thousand tonnes <small>${sgn(r.chg_1y)} y/y</small>`) },
        { name: 'Alumina into Norway', src: 'Imports from Brazil, monthly (SSB, World tr.no.alumina_imp_br)',
          lead: 'The smelters’ raw material', status: 'in sample',
          test: 'The level is right (1.8–2.2 tonnes per tonne of metal), the timing too lumpy to lead (T-66)', note: 'T-66-alumina-flows-vs-hydro.md',
          href: 'world.html#companies', read: series('tr.no.alumina_imp_br', (r) => `${nf(r.last)} thousand tonnes`) },
        { name: 'Smelter outages', src: 'Nord Pool’s open outage messages for Hydro’s five Norwegian smelters (api.plant_outages)', only: ['NHY'],
          lead: 'A pot line that stands for four hours can freeze', status: 'in sample', test: '158 unplanned stops since 2013, most under an hour; a whole line out for four hours four times', href: 'world.html', read: caseLine('outage') },
        { name: 'Rain at Alunorte', src: 'Open-Meteo’s forecast for Barcarena, ten days (api.site_rain)', only: ['NHY'],
          lead: 'Over 200 mm in half a day halved the refinery for a year in 2018', status: 'untested', test: 'One event in eight years', href: 'world.html', read: caseLine('rain') },
        { name: 'Ships at the smelters', src: 'Kystverket’s AIS at Hydro’s quays (api.asset_ship_calls)',
          lead: 'Cargo calls before the monthly trade data', status: 'untested', test: 'Sampled since 16 Dec 2026',
          href: 'world.html#companies',
          read: async () => { const n = await count('asset_ship_calls?ticker=eq.NHY'); return n == null ? null : { v: `${nf(n)} calls recorded`, d: null }; } },
        { name: 'Power in the south', src: 'Day-ahead price in NO2 (World pwr.no2)', lead: 'The smelters’ power cost at the margin',
          status: 'untested', test: 'Context: Hydro’s power is mostly on long contracts', href: 'world.html#norway',
          read: series('pwr.no2', (r) => `NOK ${nf(r.last, 2)}/kWh`) },
      ] },
    { id: 'airlines', name: 'Airlines', glyph: '✈', tickers: 'NAS',
      match: (c) => c.industry === 'Airlines',
      drives: 'Passengers × yield − fuel; cancellations and delays cost both.',
      lines: [
        { name: 'On time, this month', src: 'Every departure from Norwegian airports at Avinor, counted day by day (api.airline_month)',
          lead: 'Punctuality and cancellations before the monthly traffic report', status: 'live',
          test: 'Each month is frozen and graded on Norwegian’s own figure (T-63)', href: 'world.html#companies',
          read: async () => {
            const r = await get('airline_month?carrier=eq.Norwegian&select=month,flights,on_time_pct,reg_pct,frozen_at&order=month.desc&limit=1'); if (!r || !r[0]) return null;
            const x = r[0]; return { v: `${nf(x.on_time_pct, 1)} % on time <small>${nf(x.reg_pct, 1)} % flown · ${nf(x.flights)} flights in ${monthName(x.month)}</small>`, d: x.frozen_at };
          } },
      ] },
    { id: 'insurers', name: 'Insurers', glyph: '☂', tickers: 'GJF · PROT · STB',
      match: (c) => ['GJF', 'PROT', 'STB'].includes(c.ticker),
      drives: 'What customers pay, less claims. When prices rise faster than repairs, claims take less a year later. A storm moves a quarter, hardly the share.',
      lines: [
        { name: 'What insurance costs against repairs', src: 'Statistics Norway’s prices of insurance, car repairs, spare parts and building, a third each (api.insurer_prices)',
          lead: 'Claims a year later', status: 'in sample', test: '25 years: each point has meant 0.4 kroner less to claims of every 100 the year after. For 2027 it says 5 less, graded when the figures are in (T-148)', href: 'playbooks.html#lights',
          read: async (ctx) => {
            const r = await get(`insurer_light?select=ticker,land:doc->land&ticker=eq.${ctx ? ctx.ticker : 'GJF'}`), L = r && r[0] && r[0].land; if (!L || !L.now) return null; const top = (L.rows || [])[0];
            return ctx && ctx.ticker === 'PROT' && top ? { v: `${sgn(L.rise)} <small>where it sells, against ${sgn(L.cost)} for what it pays for; ${esc(top[0])} ${sgn(top[2])}</small>`, d: L.now[0] } : { v: `${sgn(L.now[1])} <small>against ${sgn(L.now[2])} for repairs, parts and building in Norway</small>`, d: L.now[0] };
          } },
        { name: 'What will have gone out of every 100 kroner', src: 'Our one forecast for the report, division by division, as a share of what customers pay (api.insurer_ahead)', only: ['GJF', 'PROT'],
          lead: 'The next report', status: 'untested', test: 'Frozen every day, held against the report from Q4 2026 (T-147)', href: 'playbooks.html#lights',
          read: async (ctx) => {
            const r = await get(`insurer_light?select=ticker,name:doc->>name,a:doc->ahead&ticker=eq.${ctx ? ctx.ticker : 'GJF'}`), a = r && r[0] && r[0].a; if (!a || a.what !== 'sea') return null;
            return { v: `${nf(Math.floor(a.v + .5))} <small>${ctx ? '' : esc(r[0].name) + ', '}${esc(a.q)}; ${nf(Math.floor(a.was + .5))} a year before</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'The savings Storebrand looks after', src: 'World shares in kroner and the Swedish krona, three times a day (api.insurer_ahead)', only: ['STB'],
          lead: 'What it is paid for, a quarter ahead', status: 'in sample', test: 'Off by 1.2 % in the typical quarter since 2017, against 2.6 % for the usual growth; the next report grades it (T-147)', href: 'playbooks.html#lights',
          read: async () => {
            const r = await get('insurer_light?select=a:doc->ahead&ticker=eq.STB'), a = r && r[0] && r[0].a; if (!a || a.what !== 'aum') return null;
            return { v: `NOK ${nf(a.v)} bn <small>at the end of ${esc(a.q)}; ${nf(a.last)} three months before</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'What the last storm cost the country', src: 'Norway’s Natural Perils Pool (api.storm_bills)',
          lead: 'A quarter’s claims, weeks before the report', status: 'in sample', test: 'Six storms, floods and slides since 2015: in the middle one Gjensidige’s share moved 0.0 % against the exchange the day after', href: 'playbooks.html#lights',
          read: async () => {
            const r = await get('storm_bills?nok_m=not.is.null&select=day,event,nok_m&order=day.desc&limit=1'); if (!r || !r[0]) return null;
            return { v: `NOK ${nf(r[0].nok_m)} m <small>${esc(r[0].event)}</small>`, d: r[0].day };
          } },
        byDivision(['STB']),
        { name: 'Share of the natural-perils pool', src: 'Each insurer’s part of Norway’s common pool for storm, flood and landslide (api.natpool_key)',
          lead: 'Who pays how much when a storm hits', status: 'untested', test: 'The key is last year’s; no large event since we began (T-65)', href: 'world.html#companies',
          read: async (ctx) => {
            const r = await get('natpool_key?order=year.desc,share_pct.desc&select=year,company,share_pct,listed&limit=200'); if (!r || !r.length) return null;
            const y = r[0].year, own = r.filter((x) => x.year === y && (x.listed || []).some((l) => !ctx || l.ticker === ctx.ticker));
            if (!own.length) return null;
            return { v: ctx ? `${nf(own.reduce((a, x) => a + (+x.share_pct || 0), 0), 1)} % <small>of the pool's claims</small>` : `${esc(own[0].company.replace(/ (ASA|NUF|AS).*$/, ''))} ${nf(own[0].share_pct, 1)} %`, d: null, dLabel: String(y) };
          } },
        { name: 'Weather warnings in force', src: 'MET Norway’s and NVE’s warnings, yellow and up (api.natperil_warnings)',
          lead: 'Claims a quarter before they are reported', status: 'untested', test: 'Collected since 20 Dec 2026 (T-65)', href: 'world.html#companies',
          read: async () => {
            const r = await get(`natperil_warnings?ends=gt.${new Date().toISOString()}&select=level,level_n,peril,updated_at&order=level_n.desc&limit=200`); if (!r) return null;
            if (!r.length) return { v: 'none', d: new Date().toISOString() };
            const red = r.filter((x) => x.level_n >= 3).length;
            return { v: `${r.length} in force <small>${red ? `${red} orange or red` : 'all yellow'} · ${esc(r[0].peril)}</small>`, d: r[0].updated_at };
          } },
      ] },
    { id: 'customers', name: 'Living off customers', glyph: '♣', tickers: 'TEL · ORK · NOD · TOM · ATEA · VEND · EPR · BRG',
      match: (c) => ['TEL', 'ORK', 'NOD', 'TOM', 'ATEA', 'VEND', 'EPR', 'BRG'].includes(c.ticker),
      drives: 'What customers pay, and how much of it is kept. The price counts on growth, so the question is whether a company does what it has promised.',
      lines: [
        { name: 'Nordic’s own range for the next quarter', src: 'Nordic’s reports since 2019, and where in its range sales ended (api.tree_ahead)', only: ['NOD'],
          lead: 'Sales up to three months before the report', status: 'in sample', test: '31 quarters: above the middle in 24, by 2.4 % in the typical one. For each per cent above it the share did 0.8 % better on the day; graded from Q4 2026 (T-152)', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('company_tree?select=a:doc->ahead&ticker=eq.NOD'), a = r && r[0] && r[0].a; if (!a) return null;
            return { v: `USD ${nf(a.v)} m <small>expected in ${esc(a.q)}; its range is ${nf(a.lo)}–${nf(a.hi)}</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'What Tomra says about its orders', src: 'Its order books, and how much of them it says becomes sales in the next quarter (api.tree_ahead)', only: ['TOM'],
          lead: 'Sales up to three months before the report', status: 'in sample', test: 'As much or more came in 34 of 44 cases since 2014. Since 2024 the typical miss is 2–3 %, a third of our own rule’s; graded from Q4 2026 (T-152)', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('company_tree?select=a:doc->ahead&ticker=eq.TOM'), a = r && r[0] && r[0].a; if (!a) return null;
            return { v: `EUR ${nf(a.v)} m <small>expected in ${esc(a.q)}; ${nf(a.was)} a year before</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'What shops like Europris sell', src: 'Statistics Norway, table 07129: what other non-specialised shops in Norway sell, out about a month after (api.tree_facts)', only: ['EPR'],
          lead: 'The growth of Europris’s own chain, weeks before it reports', status: 'in sample', test: '45 quarters since 2015: 2.8 points off in the typical one against 4.1 for its usual growth. It has told nothing about the share on the day. Graded from Q4 2026 (T-152)', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('tree_facts?ticker=eq.EPR&what=eq.trade&select=at,v'), x = r && r[0], M = x && x.v.months; if (!M) return null;
            const k = Object.keys(M).sort().pop(), was = M[`${+k.slice(0, 4) - 1}${k.slice(4)}`]; if (!was) return null;
            return { v: `${sgn(100 * (M[k] / was - 1))} <small>in ${new Date(k + '-15').toLocaleDateString('en-GB', { month: 'long' })} against a year before</small>`, d: x.at };
          } },
        { name: 'Atea’s own range for the next quarter', src: 'Its report, and what it has said before (api.report_lines)', only: ['ATEA'],
          lead: 'Operating profit up to three months before the report', status: 'in sample', test: 'Three ranges before this one: two ended inside, one just above. Too few to say more; graded from Q4 2026 (T-152)', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('company_tree?select=a:doc->ahead&ticker=eq.ATEA'), a = r && r[0] && r[0].a; if (!a || a.lo == null) return null;
            return { v: `NOK ${nf(a.lo)}–${nf(a.hi)} m <small>in ${esc(a.q)}; ${nf(a.was)} a year before</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'The tonnes Borregaard has told', src: 'Its report: lignin and cellulose in the next quarter, times the last quarter’s price (api.report_lines)', only: ['BRG'],
          lead: 'Sales up to three months before the report', status: 'in sample', test: 'The tonnes are 4 % off in the typical quarter (26 cases since the end of 2021). The sales they give are 5 % off on average, against 10 for our own rule; graded from Q4 2026 (T-152)', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('company_tree?select=a:doc->ahead&ticker=eq.BRG'), a = r && r[0] && r[0].a; if (!a) return null;
            return { v: `NOK ${nf(a.v)} m <small>before depreciation expected in ${esc(a.q)}; ${nf(a.was)} a year before</small>`, d: null, dLabel: a.date ? `report ${day(a.date)}` : '' };
          } },
        { name: 'Cellulose the EU buys from Norway', src: 'Eurostat, customs code 4702. Only Borregaard makes it here (api.tree_facts)', only: ['BRG'],
          lead: 'Borregaard’s sales of cellulose, two months after', status: 'in sample', test: 'It follows what Borregaard sells (rank 0.7, 23 quarters), and tells no more than its own words. Shown, not used', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('tree_facts?ticker=eq.BRG&what=eq.eu&select=at,v'), x = r && r[0], M = x && x.v.months; if (!M) return null;
            const k = Object.keys(M).sort().pop(), was = M[`${+k.slice(0, 4) - 1}${k.slice(4)}`]; if (!was) return null;
            return { v: `${nf(1000 * M[k])} tonnes <small>in ${new Date(k + '-15').toLocaleDateString('en-GB', { month: 'long' })}, ${sgn(100 * (M[k] / was - 1))} against a year before</small>`, d: x.at };
          } },
        { name: 'Job ads on FINN', src: 'Vend’s newsletter some weeks before each report (api.tree_facts)', only: ['VEND'],
          lead: 'The number of ads in the quarter', status: 'in sample', test: 'It tells how many ads there are. What they bring in our own rule tells as well. Shown, not used', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('tree_facts?ticker=eq.VEND&what=eq.ads&select=at,v'), x = r && r[0]; if (!x || !x.v.jobs) return null;
            return { v: `${sgn(x.v.jobs[1], 0)} <small>in ${esc(x.v.months)} against a year before${x.v.homes ? `; homes ${sgn(x.v.homes[1], 0)}` : ''}${x.v.cars ? `, cars from dealers ${sgn(x.v.cars[1], 0)}` : ''}</small>`, d: x.at };
          } },
        { name: 'Wireless chips sold from Taiwan', src: 'Realtek’s monthly sales, told by the tenth of the month after (api.tree_facts)', only: ['NOD'],
          lead: 'Demand for chips like Nordic’s, two months ahead', status: 'in sample', test: 'Little use: what it tells, Nordic’s own last quarter has told already. Kept as a sign of the weather in the industry', href: 'playbooks.html#wood',
          read: async () => {
            const r = await get('tree_facts?ticker=eq.NOD&what=eq.taiwan&select=at,v'), x = r && r[0]; if (!x) return null;
            return { v: `${sgn(x.v.chg)} <small>in ${esc(x.v.months)} against a year before</small>`, d: x.at };
          } },
        { name: 'Own shares bought back', src: 'The weekly messages on NewsWeb (api.tree_facts)', only: ['TEL', 'ORK', 'VEND'],
          lead: 'How much of the company each share is', status: 'untested', test: 'Read by rule every week since January 2026', href: 'playbooks.html#wood',
          read: async (ctx) => {
            const r = await get(`tree_facts?ticker=eq.${ctx ? ctx.ticker : 'ORK'}&what=like.bb:*&select=at,v&order=at.desc&limit=1`), x = r && r[0]; if (!x) return null;
            return { v: `NOK ${nf(x.v.week_nok / 1e6)} m <small>${ctx ? '' : 'Orkla, '}in the last week told; ${nf(x.v.nok / 1e9, 1)} bn under the programme</small>`, d: x.at };
          } },
        { name: 'Days until Britain begins with deposits', src: 'British law: 1 October 2027. 25,000 machines in the first round', only: ['TOM'],
          lead: 'Tomra’s first machines', status: 'untested', test: 'Nine countries have begun since 2022. Spain and Greece missed their dates', href: 'playbooks.html#wood',
          read: async () => { const n = Math.ceil((Date.parse('2027-10-01') - Date.now()) / 864e5); return n > 0 ? { v: `${nf(n)} days <small>Tomra says it has about 40 % of the first machines so far</small>`, d: null, dLabel: '1 October 2027' } : null; } },
        byDivision(['TEL', 'ORK', 'NOD', 'TOM', 'ATEA', 'VEND', 'EPR', 'BRG']),
      ] },
  ];

  const ST = { 'untested': 'st-u', 'in sample': 'st-s', 'live': 'st-l' };
  const ago = (d) => {
    if (!d) return ''; const days = Math.floor((Date.now() - new Date(d)) / 864e5);
    return days <= 0 ? 'today' : days === 1 ? '1 day ago' : `${days} days ago`;
  };
  const when = (r) => r && r.d ? `${day(r.d)}<small>${ago(r.d)}</small>` : (r && r.dLabel ? esc(r.dLabel) : '');

  /* ── the dossier's panel: one card per observable of the company's industry ── */
  const bookFor = (ctx) => BOOKS.find((b) => b.match(ctx)) || null;
  async function panel(el, ctx) {
    const b = bookFor(ctx); if (!b) return null;
    const lines = b.lines.filter((l) => !l.page && (!l.only || l.only.includes(ctx.ticker)));
    const got = await Promise.all(lines.map((l) => l.read(ctx).catch(() => null)));
    const cards = lines.map((l, i) => ({ l, r: got[i] })).filter((x) => x.r);
    if (cards.length < 2) return null;
    const here = (h) => h && !h.startsWith('dossier.html') ? h : null;
    el.innerHTML = `<p class="ob-drives"><b>What drives ${esc(b.name === 'Aluminium' ? 'Hydro' : b.name.toLowerCase())}:</b> ${esc(b.drives.charAt(0).toLowerCase() + b.drives.slice(1))}</p>
      <div class="ob-cards">${cards.map(({ l, r }) => `<${here(l.href) ? `a href="${l.href}"` : 'div'} class="ob-card">
        <span class="ob-top"><span class="ob-name">${esc(l.name)}</span><span class="ob-st ${ST[l.status]}">${l.status}</span></span>
        <span class="ob-v">${r.v}</span>
        <span class="ob-lead">${esc(l.lead)}</span>
        <span class="ob-test">${esc(l.test)}</span>
        <span class="ob-when">${r.d ? `${day(r.d)} · ${ago(r.d)}` : esc(r.dLabel || '')}</span>
      </${here(l.href) ? 'a' : 'div'}>`).join('')}</div>`;
    return { book: b, n: cards.length, live: cards.filter((c) => c.l.status === 'live').length };
  }

  /* ── playbooks.html ── */
  function render() {
    const $ = (s) => document.querySelector(s);
    if (!$('#pbBooks')) return;
    $('#pbRail').insertAdjacentHTML('afterbegin', BOOKS.map((b) => `<a href="#${b.id}">${b.name}</a>`).join(''));
    const tally = {}; BOOKS.forEach((b) => b.lines.forEach((l) => { tally[l.status] = (tally[l.status] || 0) + 1; }));
    $('#pbTally').innerHTML = ['live', 'in sample', 'untested'].map((k) => `<span class="st ${ST[k]}">${k}</span> <b>${tally[k] || 0}</b>`).join(' &nbsp; ');
    $('#pbBooks').innerHTML = BOOKS.map((b) => `
      <section class="book" id="${b.id}">
        <div class="book-h"><h2><span class="g">${b.glyph}</span>${b.name}</h2><span class="tk">${esc(b.tickers)}</span></div>
        <p class="drives"><b>What drives profit:</b> ${esc(b.drives)}</p>
        <div class="obs">
          <div class="ob hd"><span>Observable</span><span>Latest reading</span><span>Date</span><span>Lead it should give</span><span>Test</span><span></span></div>
          ${b.lines.map((l, i) => `
          <div class="ob" id="ob-${b.id}-${i}">
            <span class="nm"><b>${esc(l.name)}</b><small>${esc(l.src)}</small></span>
            <span class="rd num" data-k="v"><span class="faint">…</span></span>
            <span class="dt num" data-k="d"></span>
            <span class="ld">${esc(l.lead)}</span>
            <span class="ts"><span class="st ${ST[l.status]}">${l.status}</span><small>${esc(l.test)}</small></span>
            <span class="go">${l.href ? `<a href="${l.href}" title="Where it is drawn">${esc(l.href.replace(/\.html.*/, ''))} →</a>` : ''}</span>
          </div>`).join('')}
        </div>
      </section>`).join('');
    BOOKS.forEach((b) => b.lines.forEach((l, i) => {
      const row = document.getElementById(`ob-${b.id}-${i}`);
      l.read().then((r) => {
        row.querySelector('[data-k=v]').innerHTML = r ? r.v : '<span class="faint">—</span>';
        row.querySelector('[data-k=d]').innerHTML = when(r);
      }).catch(() => { row.querySelector('[data-k=v]').innerHTML = '<span class="faint">—</span>'; });
    }));
    $('#pbAsof').textContent = 'read ' + new Date().toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short' });
  }
  window.PLAYBOOKS = { BOOKS, bookFor, panel };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', render); else render();
})();
