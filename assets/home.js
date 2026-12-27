/* home.js — the front page around the sky (2026-12-27): the market strip, What changed, What comes next, and the instruments,
   each drawing its own live reading instead of describing itself. Everything goes through INTEL.once / INTEL.safeGet (null on
   any failure), so a dead feed leaves its own box quiet and nothing else.
   Reads api.stock_overview, world_board, world_regime, world_brief, world_source_health, world_runs, market_brief, instruments,
   company_reading, dividend_calendar, world_calendar_upcoming, model_latest, nowcast_latest, galton_metrics, market_pulse. */
(function () {
  'use strict';
  const I = window.INTEL, $ = (id) => document.getElementById(id), G = (p) => I.once(p);
  const esc = (v) => String(v ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1) => !fin(v) ? '—' : (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const osloDay = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date());
  const dn = (s) => Math.floor(Date.parse(String(s).slice(0, 10) + 'T00:00:00Z') / 864e5), T0 = dn(osloDay);
  const day = (s, o = { day: 'numeric', month: 'short' }) => new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', Object.assign({ timeZone: 'UTC' }, o));
  const REDUCE = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const cls = (v, lim = 1e-9) => !fin(v) || Math.abs(+v) < lim ? '' : +v > 0 ? 'u' : 'd';
  const plural = (n, a, b) => `${n} ${n === 1 ? a : b}`;

  /* ── the clock: is Oslo open? ── */
  (function clock() {
    const el = $('hmOpen'); if (!el) return;
    const tick = () => { const o = new Date(new Date().toLocaleString('en-US', { timeZone: 'Europe/Oslo' })), m = o.getHours() * 60 + o.getMinutes(), wk = o.getDay() >= 1 && o.getDay() <= 5, open = wk && m >= 540 && m < 985;
      el.className = 'hm-open' + (open ? ' on' : ''); el.lastElementChild.textContent = open ? 'Oslo Børs is open' : 'Oslo Børs is closed'; };
    tick(); setInterval(tick, 30000);
  })();

  const all = I.overview(), read = Reading.all().catch(() => new Map());                     // one reading per company, the same on every page (assets/reading.js)

  /* ── the market strip ── */
  const STRIP = ['eq.osebx', 'eq.spx', 'cmd.brent', 'cmd.ttf', 'fx.usdnok', 'fx.eurnok', 'yc.no.10y', 'pwr.no2', 'nor.salmon', 'cmd.lme_al3m', 'cmd.gold', 'vol.vix'];
  const board = G(`world_board?series_id=in.(${STRIP.concat(['pol.no', 'yc.no.3y']).join(',')})&select=series_id,short,last,chg_1d,chg_ytd,chg_mode,decimals,spark,last_date`);
  function spark(a, w, h, col) {
    const v = (a || []).filter(fin).map(Number).slice(-90); if (v.length < 5) return '';
    const lo = Math.min(...v), hi = Math.max(...v), k = hi - lo || 1, p = v.map((x, i) => `${(i / (v.length - 1) * (w - 6) + 1).toFixed(1)},${(2 + (1 - (x - lo) / k) * (h - 5)).toFixed(1)}`);
    return `<svg viewBox="0 0 ${w} ${h}" aria-hidden="true"><polyline points="${p.join(' ')}" fill="none" stroke="${col}" stroke-width="1.5" stroke-linejoin="round"/><circle cx="${p[p.length - 1].split(',')[0]}" cy="${p[p.length - 1].split(',')[1]}" r="2.3" fill="${col}"/></svg>`;
  }
  const lvl = (r) => num(r.last, r.decimals ?? 2), chg = (r) => r.chg_mode === 'bp' ? `${sg(r.chg_1d, 0)} bp` : `${sg(r.chg_1d, 2)} %`;
  Promise.all([board, G('world_regime?order=obs_date.desc&limit=1&select=obs_date,label,score')]).then(([b, rg]) => {
    const B = Object.fromEntries((b || []).map((r) => [r.series_id, r])), t = STRIP.map((id) => B[id]).filter(Boolean);
    if (!t.length) { $('strip').hidden = true; return; }
    const n = { 'pwr.no2': 'Power, south', 'nor.salmon': 'Salmon, NOK/kg', 'cmd.lme_al3m': 'Aluminium', 'cmd.ttf': 'Gas, TTF', 'cmd.brent': 'Brent', 'cmd.gold': 'Gold', 'yc.no.10y': 'Norway 10y', 'eq.osebx': 'Oslo Børs', 'eq.spx': 'S&P 500', 'vol.vix': 'VIX', 'fx.usdnok': 'USD/NOK', 'fx.eurnok': 'EUR/NOK' };
    $('strip').innerHTML = t.map((r) => `<a class="st" href="world.html#matrix" title="${esc(r.short)}, ${day(r.last_date)}"><span>${n[r.series_id] || esc(r.short)}</span><b>${lvl(r)}</b><i class="${cls(r.chg_1d, 0.005)}">${chg(r)}</i>${spark(r.spark, 92, 22, 'var(--text3)')}</a>`).join('');
    regime(rg && rg[0], B);
    rates(B);
  });

  /* ── the sky ── */
  const els = { canvas: $('sky'), tip: $('skyTip'), say: $('skySay'), chips: document.querySelectorAll('#skyViews button') };
  HomeSky.wait(els);
  Promise.all([all, read, board]).then(([rows, rd, b]) => {
    const ix = (b || []).find((r) => r.series_id === 'eq.osebx');
    const ok = rows && rows.length > 20 && HomeSky.start(els, rows, { osebxYtd: ix ? ix.chg_ytd : null, read: rd });
    if (!ok) { $('skyWrap').hidden = true; $('skySay').textContent = 'The price table did not answer. The other instruments below work without it.'; }
    if (rows) $('hmCount').textContent = rows.length;
  });

  /* ── What changed (ENEXT worldintel/sources/whatchanged.py → api.market_brief) ── */
  (async () => {
    const rows = await G('market_brief?order=period_end.desc&limit=1&select=period_start,period_end,headline,items'), b = rows && rows[0];
    if (!b || !Array.isArray(b.items) || !b.items.length) { $('wc').hidden = true; return; }
    const tick = [...new Set(b.items.flatMap((i) => i.tickers || []))].filter((t) => /^[A-Z0-9.]+$/.test(t));
    const ins = tick.length ? await G(`instruments?ticker=in.(${tick.join(',')})&select=ticker,isin`) : [], ISIN = Object.fromEntries((ins || []).map((r) => [r.ticker, r.isin]));
    const at = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Oslo', weekday: 'long', hour: '2-digit', minute: '2-digit' });
    $('wcWhen').textContent = at.format(new Date(b.period_end));
    $('wcHead').textContent = String(b.headline).replace(/^(Morning|Evening) \d+ \w+:\s*/i, '').replace(/^./, (c) => c.toUpperCase()).replace(/(^|\s)-(?=\d)/g, '$1−');
    $('wcItems').innerHTML = b.items.map((i, k) => `<details class="wi"${k === 0 ? ' open' : ''}><summary><span class="wt t-${esc(String(i.tag || '').toLowerCase().replace(/[^a-z]/g, ''))}">${esc(i.tag)}</span><span class="wh">${esc(i.title)}</span></summary>
      <div class="wb"><p>${esc(i.text)}</p>${i.why ? `<p class="why">${esc(i.why)}</p>` : ''}${(i.tickers || []).length ? `<p class="wk">${i.tickers.map((t) => ISIN[t] ? `<a href="dossier.html?isin=${encodeURIComponent(ISIN[t])}">${esc(t)}</a>` : `<span>${esc(t)}</span>`).join('')}</p>` : ''}</div></details>`).join('');
  })();

  /* ── What comes next: reports, ex-dates, central banks and statistics, on one line of days ── */
  Promise.all([all, read, G(`dividend_calendar?ex_date=gte.${osloDay}&ticker=not.is.null&select=isin,ticker,ex_date,amount_nok,event_yield_pct&order=ex_date.asc&limit=14`), G('world_calendar_upcoming?order=event_date.asc&limit=40'), G('model_latest?variant=eq.guided&select=isin,ticker,years')]).then(([rows, rd, dv, cal]) => {
    const E = [], N = 52;
    const by = new Map(); for (const r of rows || []) if (r.next_report && dn(r.next_report) - T0 <= N && dn(r.next_report) >= T0) { if (!by.has(r.next_report)) by.set(r.next_report, []); by.get(r.next_report).push(r); }
    const lean = (r) => { const c = ((rd.get(r.isin) || {}).report || {}); return c.code === 'good' || c.code === 'weak' ? ` style="color:${Reading.tone(rd.get(r.isin))}" title="${c.chance} % chance of beating the analysts"` : ''; };
    for (const [d, a] of by) { a.sort((x, y) => (+y.mcap_mnok || 0) - (+x.mcap_mnok || 0));
      E.push({ d, k: 'rep', w: a.reduce((t, r) => t + (+r.mcap_mnok || 0), 0), n: a.length, h: `${a.length === 1 ? 'Report' : `${a.length} reports`}: ${a.slice(0, a.length > 4 ? 4 : 5).map((r) => `<a href="dossier.html?isin=${encodeURIComponent(r.isin)}"${lean(r)}>${esc(r.ticker)}</a>`).join(', ')}${a.length > 5 ? ` and ${a.length - 4} more` : ''}` }); }
    for (const x of (dv || []).filter((q) => dn(q.ex_date) - T0 <= N)) E.push({ d: x.ex_date, k: 'div', w: 2e4, h: `<a href="dossier.html?isin=${encodeURIComponent(x.isin)}">${esc(x.ticker)}</a> goes ex-dividend, NOK ${num(x.amount_nok, 2)}${fin(x.event_yield_pct) ? ` (${num(x.event_yield_pct, 1)} %)` : ''}` });
    const nm = { 'no.nb': 'Norges Bank’s rate decision', 'us.fomc': 'The Fed’s rate decision', 'ea.ecb': 'The ECB’s rate decision', 'no.cpi': 'Norwegian inflation', 'no.gdp': 'Norwegian GDP', 'us.cpi': 'US inflation', 'us.payrolls': 'The US jobs report' };
    for (const x of cal || []) if (nm[x.code] && dn(x.event_date) - T0 <= N) E.push({ d: x.event_date, k: 'cb', w: x.code === 'no.nb' ? 9e5 : 4e5, h: `<a href="world.html#central-banks">${nm[x.code]}</a>${x.oslo_time ? ` at ${esc(x.oslo_time)}` : ''}` });
    if (!E.length) { $('next').hidden = true; return; }
    // the heaviest dates, then in order: a line of days with every report day as a bar, and the list under it
    const days = [...new Set(E.map((e) => e.d))].map((d) => ({ d, e: E.filter((x) => x.d === d).sort((a, b) => b.w - a.w) }));
    const keep = new Set(days.slice().sort((a, b) => b.e.reduce((t, x) => t + x.w, 0) - a.e.reduce((t, x) => t + x.w, 0)).slice(0, 5).map((x) => x.d)); days.sort((a, b) => a.d < b.d ? -1 : 1).slice(0, 4).forEach((x) => keep.add(x.d));
    const W = 560, H = 68, mx = Math.max(...days.map((x) => (x.e.find((q) => q.k === 'rep') || {}).n || 0), 1), X = (d) => 8 + (dn(d) - T0) / N * (W - 16);
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Reports, ex-dates and decisions over the next ${N} days">`;
    for (let i = 0; i <= N; i += 7) s += `<line x1="${8 + i / N * (W - 16)}" x2="${8 + i / N * (W - 16)}" y1="4" y2="${H - 25}" stroke="rgba(255,255,255,.06)"/>`;
    for (const x of days) { const r = x.e.find((q) => q.k === 'rep'); if (r) { const h = 4 + 30 * Math.sqrt(r.n / mx); s += `<rect x="${X(x.d) - 3}" y="${H - 26 - h}" width="6" height="${h}" rx="2" fill="#f5a623"><title>${day(x.d)}: ${plural(r.n, 'report', 'reports')}</title></rect>`; }
      if (x.e.some((q) => q.k === 'cb')) s += `<circle cx="${X(x.d)}" cy="8" r="3.6" fill="#4fc3f7"/>`; if (x.e.some((q) => q.k === 'div')) s += `<rect x="${X(x.d) - 2.5}" y="${H - 22}" width="5" height="5" rx="1" transform="rotate(45 ${X(x.d)} ${H - 19.5})" fill="#43e097"/>`; }
    s += `<line x1="0" x2="${W}" y1="${H - 26}" y2="${H - 26}" stroke="rgba(255,255,255,.16)"/><text x="4" y="${H - 2}" class="tl">today</text><text x="${W - 4}" y="${H - 2}" text-anchor="end" class="tl">${day(new Date((T0 + N) * 864e5).toISOString())}</text></svg>`;
    $('nextLine').innerHTML = s;
    $('nextList').innerHTML = days.filter((x) => keep.has(x.d)).slice(0, 8).map((x) => `<li><span class="nd"><b>${day(x.d, { day: 'numeric', month: 'short' })}</b>${dn(x.d) === T0 ? 'today' : dn(x.d) - T0 === 1 ? 'tomorrow' : `in ${dn(x.d) - T0} days`}</span><span class="ne">${x.e.slice(0, 3).map((q) => `<span class="k-${q.k}">${q.h}</span>`).join('')}</span></li>`).join('');
  });

  /* ═══ the instruments ═══════════════════════════════════════════════════════ */
  const put = (id, txt, svg) => { const c = $(id); if (!c) return; if (txt) c.querySelector('.hc-t').innerHTML = txt; if (svg) c.querySelector('.hc-v').innerHTML = svg; };

  // models: next year's EPS against consensus × our value against the price, every model
  Promise.all([G('model_latest?variant=eq.guided&select=isin,ticker,years'), read]).then(([m, rd]) => {
    const P = (m || []).map((r) => { const y = (r.years || []).slice(-1)[0] || {}, n = (rd.get(r.isin) || {}).normal || {}; return n.pay != null && y.consensus_eps > 0 ? { t: r.ticker, x: (y.eps / y.consensus_eps - 1) * 100, y: n.pay - n.ordinary, pay: n.pay, n: +y.consensus_n || 0 } : null; }).filter(Boolean);
    if (P.length < 4) return;
    const W = 460, H = 190, L = 60, X = (v) => W / 2 + clamp(v, -L, L) / L * (W / 2 - 26), Y = (v) => H / 2 - clamp(v, -10, 10) / 10 * (H / 2 - 16), pick = P.filter((p) => p.n >= 3).sort((a, b) => Math.hypot(b.x / 6, b.y) - Math.hypot(a.x / 6, a.y)).slice(0, 5);
    const lab = []; const s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Every company model: earnings against the analysts, and what a normal year pays a buyer"><line x1="0" x2="${W}" y1="${H / 2}" y2="${H / 2}" stroke="rgba(255,255,255,.13)"/><line x1="${W / 2}" x2="${W / 2}" y1="0" y2="${H}" stroke="rgba(255,255,255,.13)"/>
      <text x="${W - 2}" y="${H - 3}" text-anchor="end" class="tl">earns more than the analysts say →</text><text x="2" y="10" class="tl">↑ a normal year pays more than ordinary</text>` +
      P.map((p) => `<circle cx="${X(p.x).toFixed(1)}" cy="${Y(p.y).toFixed(1)}" r="${p.n >= 3 ? 5 : 4}" fill="${p.n >= 3 ? '#23a2d5' : '#0b0f17'}" stroke="${p.n >= 3 ? '#0b0f17' : '#5f6a80'}" stroke-width="${p.n >= 3 ? 2 : 1.5}"><title>${esc(p.t)}: profit ${sg(p.x, 0)} % against the analysts, a normal year pays ${num(p.pay, 1)} %</title></circle>`).join('') +
      pick.map((p) => { const x = X(p.x), y = Y(p.y); if (lab.some((q) => Math.abs(q[0] - x) < 40 && Math.abs(q[1] - y) < 13)) return ''; lab.push([x, y]); return `<text x="${(x + (x > W - 60 ? -9 : 9)).toFixed(1)}" y="${(y + 4).toFixed(1)}" text-anchor="${x > W - 60 ? 'end' : 'start'}" class="tb">${esc(p.t)}</text>`; }).join('') + '</svg>';
    const up = P.filter((p) => p.x > 3).length, dn2 = P.filter((p) => p.x < -3).length;
    put('cModels', `<b>${m.length}</b> companies modelled. On next year’s earnings we are above the analysts on ${up} and below them on ${dn2}.`, s);
  });

  // the radar: rings of days, the largest companies that report within them, coloured by our forecast of the report
  Promise.all([all, read]).then(([rows, rd]) => {
    const W = 340, H = 190, cx = W / 2, cy = H / 2 + 4, T = 66, S = Reading.season(rd), R = (rows || []).filter((r) => r.next_report && dn(r.next_report) >= T0 && dn(r.next_report) - T0 <= T && +r.mcap_mnok > 0).sort((a, b) => b.mcap_mnok - a.mcap_mnok).slice(0, 34);
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="The largest companies by days to their next report, coloured by our forecast of it">`;
    [66, 44, 22].forEach((d) => { const r = 18 + d / T * 118; s += `<ellipse cx="${cx}" cy="${cy}" rx="${r}" ry="${r * 0.6}" fill="none" stroke="rgba(255,255,255,.12)"/><text x="${cx}" y="${cy - r * 0.6 - 3}" text-anchor="middle" class="tl">${d} days</text>`; });
    s += `<circle cx="${cx}" cy="${cy}" r="11" fill="#f5a623" opacity=".25"/><circle cx="${cx}" cy="${cy}" r="5" fill="#f5a623"/>`;
    R.forEach((r, i) => { const q = 18 + (dn(r.next_report) - T0) / T * 118, a = 0.5 + i * 2.4, x = cx + Math.cos(a) * q, y = cy + Math.sin(a) * q * 0.6, big = i < 7; s += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${(2.5 + 6 * Math.sqrt(r.mcap_mnok / R[0].mcap_mnok)).toFixed(1)}" fill="${Reading.tone(rd.get(r.isin))}"/>${big ? `<text x="${(x + (x > cx ? 11 : -11)).toFixed(1)}" y="${(y + 4).toFixed(1)}" text-anchor="${x > cx ? 'start' : 'end'}" class="tb">${esc(r.ticker)}</text>` : ''}`; });
    put('cRadar', S.list.length ? `<b>${plural(S.list.length, 'report', 'reports')}</b> this season: <span style="color:${Reading.TONE.good}">${S.good} likely to beat</span> the analysts, <span style="color:${Reading.TONE.weak}">${S.weak} to miss</span>, ${S.even} a coin toss.` : 'No report dates on file.', s + '</svg>');
  });

  // the world: the regime dial and today's top line
  function regime(r) {
    if (!r) return; const v = clamp(+r.score, -2, 2), a = Math.PI * (1 - (v + 2) / 4), W = 240, cx = W / 2, cy = 104, R = 84, pt = (t, q) => [cx + Math.cos(t) * q, cy - Math.sin(t) * q];
    const arc = (a0, a1, c) => { const [x0, y0] = pt(a0, R), [x1, y1] = pt(a1, R); return `<path d="M${x0.toFixed(1)} ${y0.toFixed(1)}A${R} ${R} 0 0 1 ${x1.toFixed(1)} ${y1.toFixed(1)}" fill="none" stroke="${c}" stroke-width="13"/>`; }, [nx, ny] = pt(a, R - 14), w = /ON/.test(r.label) ? 'Risk-on' : /OFF/.test(r.label) ? 'Risk-off' : 'Neutral';
    put('cWorld', null, `<svg viewBox="0 0 ${W} 132" role="img" aria-label="Risk regime: ${w}, ${sg(r.score, 2)}">${arc(Math.PI, Math.PI * 0.63, 'rgba(240,96,96,.75)')}${arc(Math.PI * 0.615, Math.PI * 0.385, 'rgba(138,150,174,.5)')}${arc(Math.PI * 0.37, 0, 'rgba(67,224,151,.75)')}<line x1="${cx}" y1="${cy}" x2="${nx.toFixed(1)}" y2="${ny.toFixed(1)}" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/><circle cx="${cx}" cy="${cy}" r="5" fill="#fff"/><text x="${cx}" y="128" text-anchor="middle" class="tg">${w}</text></svg>`);
  }
  // the World card speaks for the companies: what has been seen and who it touches (assets/watch.js); the day's brief when nothing stands out
  (window.Watch ? Watch.all().catch(() => []) : Promise.resolve([])).then((C) => {
    const L = Watch.groups((C || []).filter((c) => c.state !== 'usual')).slice(0, 6).map((g) => { const w = g.who.filter((x) => x.v).slice(0, 4); return esc(g.seen.replace(/\.$/, '')) + (g.kind === 'price' && w.length ? `: ${w.map((x) => `${esc(x.n)} <b style="color:${x.d > 0 ? '#43e097' : '#f06060'};font-weight:500">${x.v}</b>`).join(', ')} on next year’s profit.` : '.'); });
    return L.length ? L : G('world_brief?order=brief_date.desc,rank.asc&limit=8&select=brief_date,rank,headline,anchor').then((b) => (b || []).filter((x) => x.brief_date === b[0].brief_date).map((x) => esc(x.headline) + '.'));
  }).then((t) => { if (!t || !t.length) return; const el = $('cWorld').querySelector('.hc-t'); let k = 0; const put1 = () => { el.innerHTML = t[k % t.length]; }; put1();
    if (!REDUCE && t.length > 1) setInterval(() => { if (document.hidden) return; el.classList.add('fade'); setTimeout(() => { k++; put1(); el.classList.remove('fade'); }, 400); }, 8000);
  }).catch(() => {});

  // the banks: our next-quarter EPS against consensus, one bar a bank
  Promise.all([all, G('nowcast_latest?variant=eq.guided&surprise_pct=not.is.null&select=isin,ticker,period,fiscal_year,surprise_pct,asof_date')]).then(([rows, n]) => {
    // only quarters still being nowcast (a reported one keeps its last row in the view), and only banks three analysts or more
    // follow: against a single estimate the gap says more about the estimate (Grong +171 %)
    const bank = new Set((rows || []).filter((r) => /^Banks/.test(r.industry || '') && +r.eps_n >= 3).map((r) => r.isin)), q = (n || []).filter((r) => bank.has(r.isin) && T0 - dn(r.asof_date) <= 4), f = q.map((r) => r.fiscal_year * 10 + +String(r.period).slice(1)).sort()[0];
    const B = q.filter((r) => r.fiscal_year * 10 + +String(r.period).slice(1) === f).map((r) => ({ t: r.ticker, v: +r.surprise_pct })).sort((a, b) => b.v - a.v); if (B.length < 4) return;
    const W = 460, H = 150, bw = Math.min(26, (W - 8) / B.length - 3), X = (i) => 4 + i * ((W - 8) / B.length), M = Math.max(12, Math.min(40, Math.max(...B.map((b) => Math.abs(b.v))))), y0 = H * 0.5, k = (H * 0.5 - 18) / M;
    put('cBanks', `Our ${q.find((r) => r.fiscal_year * 10 + +String(r.period).slice(1) === f).period} earnings against the analysts’ for the <b>${B.length}</b> banks that three or more follow: ${B.filter((b) => b.v > 3).length} above, ${B.filter((b) => b.v < -3).length} below, ${B.filter((b) => Math.abs(b.v) <= 3).length} in line.`,
      `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Nowcast against consensus by bank">${B.map((b, i) => { const h = Math.max(1.5, Math.min(M, Math.abs(b.v)) * k); return `<rect x="${X(i).toFixed(1)}" y="${(b.v >= 0 ? y0 - h : y0).toFixed(1)}" width="${bw.toFixed(1)}" height="${h.toFixed(1)}" rx="2" fill="${b.v >= 0 ? '#23a2d5' : '#cb7f00'}"><title>${esc(b.t)} ${sg(b.v)} %</title></rect>`; }).join('')}<line x1="0" x2="${W}" y1="${y0}" y2="${y0}" stroke="rgba(255,255,255,.2)"/>
      <text x="${X(0)}" y="11" class="tb">${esc(B[0].t)} ${sg(B[0].v, 0)} %</text><text x="${W - 4}" y="${H - 3}" text-anchor="end" class="tb">${esc(B[B.length - 1].t)} ${sg(B[B.length - 1].v, 0)} %</text></svg>`);
  });

  // Galton: the weekly book, compounded. realized_return on a row is the week before it (the page's pairing rule)
  Promise.all([G('galton_metrics?select=rebalance_date,realized_return&order=rebalance_date.asc'), G('rpc/world_history?ids=%7Beq.osebx%7D&since=2026-05-20')]).then(([m, h]) => {
    const a = (m || []).filter((r) => fin(r.realized_return)); if (a.length < 4) return; let v = 1; const c = [[m[0].rebalance_date, 0]].concat(a.map((r) => [r.rebalance_date, ((v *= 1 + +r.realized_return) - 1) * 100]));
    // Oslo Børs at the last close before each rebalancing day, from the same start
    const ix = h && h[0], at = (d) => { let v0 = null; if (ix) for (let i = 0; i < ix.dates.length; i++) { if (ix.dates[i] >= d) break; if (fin(ix.vals[i])) v0 = +ix.vals[i]; } return v0; }, o0 = at(c[0][0]), o = o0 ? c.map((q) => (at(q[0]) / o0 - 1) * 100) : [];
    const W = 300, H = 130, ys = c.map((p) => p[1]).concat(o), lo = Math.min(...ys), hi = Math.max(...ys), X = (i) => 3 + i / (c.length - 1) * (W - 12), Y = (y) => 8 + (1 - (y - lo) / (hi - lo || 1)) * (H - 22), e = c[c.length - 1];
    const p = c.map((q, i) => `${X(i).toFixed(1)},${Y(q[1]).toFixed(1)}`).join(' ');
    put('cGalton', `A long-short book rebalanced every Monday since ${day(m[0].rebalance_date, { month: 'long' })}: <b>${sg(e[1])} %</b> in ${a.length} weeks${o.length ? `, against ${sg(o[o.length - 1])} % for Oslo Børs (grey)` : ''}.`, `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="The Galton book, compounded weekly"><line x1="0" x2="${W}" y1="${Y(0)}" y2="${Y(0)}" stroke="rgba(255,255,255,.16)"/>${o.length ? `<polyline points="${o.map((v2, i) => `${X(i).toFixed(1)},${Y(v2).toFixed(1)}`).join(' ')}" fill="none" stroke="#8a96ae" stroke-width="1.6" stroke-linejoin="round"/>` : ''}<polyline points="${p}" fill="none" stroke="#f5a623" stroke-width="2.2" stroke-linejoin="round"/><circle cx="${X(c.length - 1)}" cy="${Y(e[1])}" r="4" fill="#f5a623"/></svg>`);
  });

  // Fastrente: days to the next 10.–17. window of an even month, and the rates
  function rates(B) {
    const t = new Date(T0 * 864e5); let y = t.getUTCFullYear(), m = t.getUTCMonth() + 1; if (m % 2 || t.getUTCDate() > 17) { m += m % 2 ? 1 : 2; if (m > 12) { m -= 12; y++; } }
    const open = Date.UTC(y, m - 1, 10) / 864e5, d = open - T0, on = d <= 0, r = [['Norges Bank', 'pol.no'], ['3 years', 'yc.no.3y'], ['10 years', 'yc.no.10y']].filter(([, id]) => B[id]);
    put('cRates', on ? `The window to lock your student-loan rate is <b>open</b> until the 17th.` : `The next window to lock your student-loan rate opens <b>${day(new Date(open * 864e5).toISOString(), { day: 'numeric', month: 'long' })}</b>, in ${d} days.`,
      `<div class="rt">${r.map(([l, id]) => `<span><b>${num(B[id].last, 2)} %</b>${l}</span>`).join('')}</div>`);
  }

  // dividends, the tape, the playbooks
  G(`dividend_calendar?ex_date=gte.${osloDay}&ticker=not.is.null&select=ticker,ex_date,event_yield_pct&order=ex_date.asc&limit=5`).then((d) => {
    if (d) put('cPort', d.length ? `Your holdings, their risk and their dividends. Next to go ex: ${d.slice(0, 3).map((x) => `<b>${esc(x.ticker)}</b> ${day(x.ex_date)}`).join(', ')}.` : 'Your holdings, their risk and their dividends.');
  });
  G('market_pulse').then((p) => {
    const r = p && p[0]; if (!r || !fin(r.market_dark_pct)) return; const a = +r.market_dark_pct, b = +r.market_dark_pct_avg, mx = Math.max(a, b, 5) * 1.15;
    put('cDark', `<b>${num(a)} %</b> of the last session’s volume traded off the book, against ${num(b)} % on an average day.`, `<div class="mt2"><span style="width:${a / mx * 100}%"></span><i style="left:${b / mx * 100}%"></i></div>`);
  });
  addEventListener('load', () => { const P = window.PLAYBOOKS; if (!P) return; const l = P.BOOKS.flatMap((b) => b.lines), n = (s) => l.filter((x) => x.status === s).length;
    put('cPlay', `<b>${l.length}</b> things we can measure before ${P.BOOKS.length} industries report. ${n('live')} are live calls, ${n('in sample')} tested on history, ${n('untested')} not tested yet.`); });

  /* ── data health, in the footer (the same rule as the World page) ── */
  Promise.all([I.safeGet('world_source_health?select=source,last_status,last_success,cadence_min,stale_after_min,consecutive_failures'), I.safeGet('world_runs?select=started_at,finished_at&order=run_id.desc&limit=1')]).then(([h, r]) => {
    if (!h || !h.length) return; const now = Date.now(), ok = h.filter((x) => I.sourceHealth(x, now).state === 'ok').length, p = I.pipelineHealth(r && r[0] ? r[0].finished_at || r[0].started_at : null, now), el = $('hmHealth');
    el.className = 'hm-health ' + (p.state === 'bad' || ok < h.length * 0.85 ? 'warn' : 'ok'); el.lastElementChild.textContent = p.state === 'bad' ? 'the data pipeline has stopped' : `${ok} of ${h.length} data sources fresh`;
  });
})();
