/* dossier-meet.js — the dossier's hero band (T-99, 2026-12-27; from Stereo's "convergence column"): what comes from the world on
   the left, what comes from the company on the right, meeting at today's price and what that price assumes. Every chip links to
   the section behind it. The lines carry a slow drift of light toward the price (off under prefers-reduced-motion); on phones the
   three groups stack and the lines are dropped.

   DossierMeet.render(isin, assume): assume = the promise from DossierAssume.render. Reads api.stock_overview, api.model_latest,
   api.world_snapshot (the drivers' last month) and the last report's reaction. Hidden when it has fewer than two chips a side. */
(function () {
  'use strict';
  const I = window.INTEL, $ = (id) => document.getElementById(id);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1) => !fin(v) ? '—' : (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const med = (xs) => { const a = xs.filter(fin).map(Number).sort((x, y) => x - y), n = a.length; return !n ? null : n % 2 ? a[(n - 1) / 2] : (a[n / 2 - 1] + a[n / 2]) / 2; };
  const REDUCE = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const dpOf = (v) => Math.abs(v) >= 1000 ? 0 : Math.abs(v) >= 100 ? 1 : 2;

  const CSS = `
  .mt { position: relative; display: grid; grid-template-columns: minmax(0, 1fr) 250px minmax(0, 1fr); gap: 0 74px; align-items: center; margin: 22px 0 18px; padding: 16px 0; }
  .mt[hidden] { display: none; }
  .mt svg.mt-l { position: absolute; inset: 0; width: 100%; height: 100%; pointer-events: none; overflow: visible; }
  .mt-s { display: grid; gap: 9px; position: relative; z-index: 1; } .mt-s h3 { font-family: var(--sans); font-size: 12px; font-weight: 700; color: var(--text2); margin: 0 0 1px; } .mt-s.w h3, .mt-s.w .mt-c { text-align: right; }
  .mt-c { display: block; text-decoration: none; padding: 8px 13px; border: 1px solid var(--border2); border-radius: 9px; background: rgba(11,15,23,.82); transition: border-color .15s, background .15s; min-width: 0; }
  .mt-c:hover { border-color: var(--border3); background: rgba(20,27,38,.95); }
  .mt-c b { font-family: var(--mono); font-size: 15px; font-weight: 600; color: var(--text1); font-variant-numeric: tabular-nums; } .mt-c i { font-style: normal; font-family: var(--mono); font-size: 11.5px; color: var(--text2); margin-left: 8px; } .mt-c i.u { color: var(--green); } .mt-c i.d { color: var(--red); }
  .mt-c span { display: block; font-family: var(--mono); font-size: 10.5px; color: var(--text3); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .mt-p { position: relative; z-index: 1; text-align: center; padding: 18px 14px; border-radius: 16px; text-decoration: none; border: 1px solid rgba(245,166,35,.45); background: radial-gradient(ellipse 90% 90% at 50% 40%, rgba(245,166,35,.16), rgba(11,15,23,.94) 72%); box-shadow: 0 0 46px rgba(245,166,35,.13); transition: box-shadow .2s; }
  .mt-p:hover { box-shadow: 0 0 60px rgba(245,166,35,.26); }
  .mt-p small { display: block; font-family: var(--mono); font-size: 10.5px; color: var(--text3); } .mt-p strong { display: block; font-family: var(--sans); font-size: 34px; font-weight: 800; line-height: 1.15; color: var(--text1); letter-spacing: -.01em; } .mt-p em { display: block; font-style: normal; font-family: var(--mono); font-size: 12px; line-height: 1.5; color: var(--amber); margin-top: 3px; }
  @media (max-width: 960px) { .mt { grid-template-columns: minmax(0, 1fr); gap: 14px; margin: 16px 0; padding: 0; } .mt svg.mt-l { display: none; } .mt-s.w h3, .mt-s.w .mt-c { text-align: left; }
    .mt-s { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px; } .mt-s h3, .mt-s .mt-c:nth-of-type(3) { grid-column: 1 / -1; } .mt-c { padding: 8px 10px; } .mt-c b { font-size: 13.5px; } .mt-c i { margin-left: 0; display: block; font-size: 11px; } .mt-c span { white-space: normal; } .mt-p strong { font-size: 30px; } }`;

  const chip = (c) => `<a class="mt-c" href="${c.href}"><b>${c.v}</b>${c.d ? `<i class="${c.dir > 0 ? 'u' : c.dir < 0 ? 'd' : ''}">${c.d}</i>` : ''}<span>${c.t}</span></a>`;

  function lines(el) {                                // from each chip's inner edge to the price, drawn after layout
    const svg = el.querySelector('svg.mt-l'), R = el.getBoundingClientRect(), p = el.querySelector('.mt-p').getBoundingClientRect();
    if (innerWidth <= 960) { svg.innerHTML = ''; return; }
    svg.setAttribute('viewBox', `0 0 ${R.width} ${R.height}`);
    let s = '<defs><linearGradient id="mtW" x1="0" x2="1"><stop offset="0" stop-color="#23a2d5" stop-opacity=".15"/><stop offset="1" stop-color="#23a2d5" stop-opacity=".8"/></linearGradient><linearGradient id="mtC" x1="1" x2="0"><stop offset="0" stop-color="#cb7f00" stop-opacity=".15"/><stop offset="1" stop-color="#cb7f00" stop-opacity=".85"/></linearGradient></defs>';
    [...el.querySelectorAll('.mt-c')].forEach((c, i) => {
      const w = !!c.closest('.mt-s.w'), b = c.getBoundingClientRect(), sib = [...c.parentElement.querySelectorAll('.mt-c')], j = sib.indexOf(c), n = sib.length;
      const x0 = (w ? b.right : b.left) - R.left, y0 = b.top + b.height / 2 - R.top, x1 = (w ? p.left : p.right) - R.left, y1 = p.top - R.top + p.height * (j + 1) / (n + 1), mx = (x0 + x1) / 2;
      const d = `M${x0.toFixed(1)} ${y0.toFixed(1)}C${mx.toFixed(1)} ${y0.toFixed(1)} ${mx.toFixed(1)} ${y1.toFixed(1)} ${x1.toFixed(1)} ${y1.toFixed(1)}`;
      s += `<path d="${d}" fill="none" stroke="url(#${w ? 'mtW' : 'mtC'})" stroke-width="1.6"/>`;
      if (!REDUCE) for (let q = 0; q < 2; q++) s += `<circle r="2.3" fill="${w ? '#8fd8f8' : '#ffc766'}" opacity="0"><animateMotion dur="3.6s" begin="${(i * 0.43 + q * 1.8).toFixed(2)}s" repeatCount="indefinite" path="${d}"/><animate attributeName="opacity" values="0;.95;.95;0" keyTimes="0;.15;.85;1" dur="3.6s" begin="${(i * 0.43 + q * 1.8).toFixed(2)}s" repeatCount="indefinite"/></circle>`;
    });
    svg.innerHTML = s;
  }

  async function render(isin, assumeP) {
    const el = $('meet'); if (!el) return;
    const Q = encodeURIComponent(isin);
    const [all, mods, A, hist, board] = await Promise.all([I.overview(), I.once(`model_latest?isin=eq.${Q}`), Promise.resolve(assumeP).catch(() => null),
      I.once(`report_reactions?isin=eq.${Q}&order=report_session.asc`), I.once('world_snapshot?series_id=in.(eq.osebx,pol.no)&select=series_id,last,chg_1m,chg_ytd,last_date')]);
    const me = (all || []).find((s) => s.isin === isin); if (!me || !fin(me.price_nok)) return;
    const mod = (mods || []).find((m) => m.variant === 'guided'), picked = window.DossierPeers && DossierPeers.pick ? DossierPeers.pick(me, all) : { peers: [], basis: '' };
    const B = Object.fromEntries((board || []).map((r) => [r.series_id, r])), W = [], C = [];

    // from the world: what drives it, what its industry is paid, the market
    const dr = mod ? Object.values(mod.drivers || {}).filter((x) => x && x.series && x.series[0] && x.sens).sort((a, b) => (+b.swing || 0) - (+a.swing || 0)).slice(0, 2) : [];
    if (dr.length) {
      const sn = await I.once(`world_snapshot?series_id=in.(${[...new Set(dr.map((x) => x.series[0]))].join(',')})&select=series_id,last,chg_1m`) || [];
      for (const x of dr) {
        const r = sn.find((q) => q.series_id === x.series[0]); if (!r) continue;
        const pol = x.series[0].startsWith('pol.'), up = Math.sign(+x.sens);
        W.push({ v: pol ? `${num(r.last, 2)} %` : num(r.last, dpOf(+r.last)), d: pol ? (Math.abs(+r.chg_1m) > 0.5 ? `${sg(r.chg_1m, 0)} bp in a month` : 'unchanged in a month') : `${sg(r.chg_1m)} % in a month`, dir: pol || Math.abs(+r.chg_1m) < 1 ? 0 : up * Math.sign(+r.chg_1m),
          t: esc(pol ? 'Norges Bank’s policy rate' : String(x.label || '').replace(/,? ?[\d.]+[- ](month|day)s?[- ](lag|earlier).*$/i, '')) + (x.unit && !pol && !/\//.test(x.label || '') ? ` · ${esc(x.unit)}` : ''), href: '#secModel' });
      }
    }
    /* a company that is worth what it owns: its own month on the exchanges in place of a price to earnings, which says little about it */
    const nr = window.Reading ? ((await Reading.one(isin)) || {}).normal : null, owns = nr && nr.code === 'owns', hs = owns ? (((await I.once(`holding_sun?isin=eq.${encodeURIComponent(isin)}&select=at,doc`).catch(() => null)) || [])[0] || {}).doc : null;
    if (hs && hs.month && fin(hs.month.holds) && Math.abs(hs.month.holds) >= .05) W.push({ v: `${sg(hs.month.holds)} %`, d: fin(hs.month.share) ? `the share ${sg(hs.month.share)} %` : '', dir: Math.abs(hs.month.holds) < 1 ? 0 : Math.sign(hs.month.holds), t: 'what its listed shares did to its value in a month', href: '#ops' });
    const pm = owns ? null : med(picked.peers.map((p) => +p.pe_fwd > 0 ? p.pe_fwd : null));
    if (pm && picked.peers.filter((p) => +p.pe_fwd > 0).length >= 4) W.push({ v: `${num(pm)}×`, d: fin(me.pe_fwd) && me.pe_fwd > 0 ? `it trades at ${num(me.pe_fwd)}×` : '', t: `next year’s earnings, its ${picked.peers.length} peers`, href: '#secPeers' });
    if (W.length < 3 && B['eq.osebx']) W.push({ v: `${sg(B['eq.osebx'].chg_ytd)} %`, d: fin(me.rytd) ? `the share ${sg(me.rytd)} %` : '', t: `Oslo Børs ${String(B['eq.osebx'].last_date || '').slice(0, 4) < String(new Date().getFullYear()) ? `in ${B['eq.osebx'].last_date.slice(0, 4)}` : 'this year'}`, href: 'world.html#norway' });

    // from the company: what the analysts expect, what our model has, what a normal year pays, how the last report went
    if (fin(me.pe_fwd) && me.pe_fwd !== 0 && +me.eps_n >= 1) { const e = me.price_nok / me.pe_fwd;
      C.push({ v: num(e, 2), d: fin(me.eps_rev_90d) ? `${sg(me.eps_rev_90d)} % in 90 days` : '', dir: Math.abs(+me.eps_rev_90d) < 1 ? 0 : Math.sign(+me.eps_rev_90d), t: `EPS next year, ${me.eps_n} analyst${+me.eps_n > 1 ? 's' : ''}, NOK`, href: '#secReport' }); }
    const y = mod && (mod.years || []).slice(-1)[0];
    if (y && fin(y.eps)) { const g = fin(y.consensus_eps) && y.consensus_eps > 0 ? (y.eps / y.consensus_eps - 1) * 100 : null;
      C.push({ v: num(y.eps, 2), d: g != null ? `${num(Math.abs(g), 0)} % ${g >= 0 ? 'above' : 'below'} the analysts` : '', dir: g == null || Math.abs(g) < 3 ? 0 : Math.sign(g), t: `EPS for all of ${y.fy} in our model, NOK`, href: '#secModel' }); }
    // what a normal year pays, the site's one answer to "what is it worth" (api.company_reading); the model's price tag is a comparison and stays in its section
    if (nr && fin(nr.pay)) C.push({ v: `${num(nr.pay)} %`, d: `ordinary is ${num(nr.ordinary, 0)} %`, dir: 0, t: 'a normal year pays a buyer', href: '#secLong' });
    else if (nr && nr.code === 'owns') C.push({ v: num(nr.v, nr.v >= 99.5 ? 0 : nr.v >= 9.95 ? 1 : 2), d: `the share costs ${num(Math.abs(nr.gap), 0)} % ${nr.gap >= 0 ? 'less' : 'more'}`, dir: 0, t: `what one share owns, NOK${nr.count === 'ours' ? ', as we count it' : ''}`, href: '#ops' });
    else if (fin(me.target_upside) && +me.target_n >= 2) C.push({ v: num(me.price_nok * (1 + me.target_upside / 100), dpOf(+me.price_nok)), d: `${sg(me.target_upside)} %`, dir: Math.abs(+me.target_upside) < 5 ? 0 : Math.sign(+me.target_upside), t: `the mean target, ${me.target_n} analysts`, href: '#secReport' });
    const rep = (hist || []).filter((h) => h.report_session && fin(h.x_1d)).slice(-1)[0];
    if (C.length < 3 && rep) C.push({ v: `${sg(rep.x_1d * 100)} %`, d: fin(rep.surprise_pct) ? `EPS ${sg(rep.surprise_pct * 100, 0)} % on consensus` : '', dir: Math.abs(rep.x_1d) < 0.01 ? 0 : Math.sign(rep.x_1d), t: `the last report’s day, ${esc(rep.period)} ${rep.fiscal_year}`, href: '#secInto' });
    if (W.length < 2 || C.length < 2) return;

    const say = owns ? `for things ${nr.count === 'ours' ? 'we count as' : 'worth'} NOK ${num(nr.v, nr.v >= 99.5 ? 0 : nr.v >= 9.95 ? 1 : 2)}` : !A || A.none ? '' : A.mode === 'roe' ? `assumes ${num(A.x)} % on its equity for ever`
      : A.cap > 0 ? `assumes earnings grow over ${num(A.x, 0)} % a year for ten years` : A.cap < 0 ? `assumes earnings shrink over ${num(-A.x, 0)} % a year for ten years`
      : Math.abs(A.x) < 0.75 ? 'assumes earnings stand still for ten years' : `assumes earnings ${A.x > 0 ? 'grow' : 'shrink'} ${num(Math.abs(A.x))} % a year for ten years`;
    if (!document.getElementById('mtCss')) { const st = document.createElement('style'); st.id = 'mtCss'; st.textContent = CSS; document.head.appendChild(st); }
    el.innerHTML = `<svg class="mt-l" aria-hidden="true"></svg><div class="mt-s w"><h3>From the world</h3>${W.slice(0, 3).map(chip).join('')}</div>
      <a class="mt-p" href="${owns ? '#ops' : say ? '#secAssume' : '#secChart'}"><small>the price, NOK</small><strong>${num(me.price_nok, me.price_nok < 10 ? 3 : 2)}</strong>${say ? `<em>${say}</em>` : ''}</a>
      <div class="mt-s c"><h3>From the company</h3>${C.slice(0, 3).map(chip).join('')}</div>`;
    el.hidden = false;
    lines(el);
    if (document.fonts && document.fonts.ready) document.fonts.ready.then(() => lines(el));
    let t = null; addEventListener('resize', () => { clearTimeout(t); t = setTimeout(() => lines(el), 140); });
  }
  window.DossierMeet = { render };
})();
