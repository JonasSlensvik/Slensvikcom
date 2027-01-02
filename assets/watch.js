/* watch.js — out in the world: what open sources see around Oslo's companies, and what it means for them (28 Dec 2026; ENEXT worldintel/watch.py,
   docs/watch.md). Every case answers four questions, written by the engine and only drawn here: seen, means, worth, and what such things have done
   before. Companies hit by the same thing share a card. Facts beside the reading, never a verdict.
     Watch.all() → Promise<cases, best first>      Watch.groups(cases) → [{ key, kind, seen, means, worth, record, who, at, spot, rank, … }]
     Watch.tour({ feed, hero, globe, still })       the World page's first screen: cards beside the globe, which flies to each in turn
     Watch.board(el)                                a tile a company, most telling first
     Watch.company(isin, el)                        the dossier: everything seen around one company, the ordinary too → Promise<number of cases>
     Watch.month(rows) → { base, sum, parts }       what the past month's prices did to a set of companies' profits (rows: [{ isin, base }]) */
(function () {
  'use strict';
  const I = window.INTEL, esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const num = (v, dp = 0) => (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp }), sg = (v, dp = 0) => (+v > 0 ? '+' : '') + num(v, dp);
  const UP = '#43e097', DOWN = '#f06060', GREY = '#a4adbf', ICE = '#4fc3f7', AMBER = '#f5a623', CARDS = 5, STAY = 9000;
  const KIND = { price: ['◈', 'prices'], outage: ['ϟ', 'outage'], gas: ['≋', 'gas'], well: ['⊤', 'exploration'], rig: ['⊤', 'rigs'], ship: ['▲', 'ships'], harvest: ['≈', 'well-boats'], heat: ['✹', 'heat from space'], quake: ['◎', 'earthquake'], storm: ['◉', 'storm'], hazard: ['△', 'disaster'],
    rain: ['⋮', 'rain'], peril: ['△', 'weather warning'], lead: ['⧗', 'a lead on trial'], flights: ['↗', 'flights'], net: ['⌁', 'internet'], ill: ['✚', 'disease'], farm: ['≈', 'farms'], fleet: ['▲', 'fleets'], war: ['✕', 'the war'] };
  // things without a place of their own get the place that stands for them: [lon, lat, zoom]
  const SPOT = { 'European gas': [4.5, 52.2, 3.4], 'Brent oil': [1.6, 60.6, 3.2], salmon: [9, 64.6, 4.6], 'tanker freight': [56.4, 26.3, 2.8], 'the aluminium premium': [4.2, 51.9, 3.4], aluminium: [-.1, 51.5, 2.8], alumina: [-48.7, -1.5, 2.8], 'US gas': [-92.1, 30.2, 2.6], 'the dollar': [-74, 40.7, 2], 'the euro': [8.7, 50.1, 2.6],
    'Norwegian power': [7.4, 59.4, 5], tankers: [-94.6, 29.2, 2.6], cars: [122.3, 30.9, 2.6] };
  const ZOOM = { ill: 6, fleet: 2.6, quake: 2.6, storm: 2.4, hazard: 3, rain: 3, heat: 4, net: 2.6, peril: 6, flights: 5, war: 3.4 };
  const dm = (t, y) => new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'Europe/Oslo' });

  const CSS = `
  .wc { position: relative; display: block; border: 1px solid var(--border); border-radius: 11px; background: rgba(7,11,18,.74); padding: 10px 13px 11px; cursor: pointer; transition: border-color .25s, background .25s, opacity .25s; text-align: left; } .wc:hover { border-color: var(--border2); }
  .wc h4 { display: grid; grid-template-columns: 16px minmax(0, 1fr); gap: 7px; margin: 0; font-family: var(--sans); font-weight: 600; font-size: 13.5px; line-height: 1.36; letter-spacing: -.005em; color: var(--text1); text-transform: none; } .wc h4 i { font-style: normal; font-family: var(--mono); font-size: 12px; line-height: 1.5; color: ${AMBER}; text-align: center; }
  .wc-w { display: flex; flex-wrap: wrap; gap: 5px; margin: 7px 0 0 23px; } .wc-c { display: inline-flex; align-items: baseline; gap: 6px; font-family: var(--mono); font-size: 11.5px; color: var(--text2); text-decoration: none; border: 1px solid var(--border); border-radius: 6px; padding: 2px 7px; background: rgba(255,255,255,.02); white-space: nowrap; }
  .wc-c:hover { border-color: var(--border3); color: var(--text1); } .wc-c em { font-style: normal; font-variant-numeric: tabular-nums; color: ${GREY}; } .wc-c.up em { color: ${UP}; } .wc-c.dn em { color: ${DOWN}; }
  .wc-m { margin: 8px 0 0 23px; font-size: 12.5px; line-height: 1.55; color: var(--text2); } .wc-m p { margin: 0 0 5px; } .wc-m p:last-child { margin: 0; } .wc-m .rec { color: var(--text3); } .wc-m .src { font-size: 11px; color: var(--text4); } .wc-m .src a { color: var(--text3); }
  .wc .bar { position: absolute; left: 0; bottom: 0; height: 2px; width: 0; background: ${ICE}; border-radius: 0 2px 2px 11px; } .wc.on { border-color: rgba(79,195,247,.5); background: rgba(10,18,29,.93); } .wc.on .bar.go { width: 100%; transition: width ${STAY}ms linear; }
  .feed .wc .wc-m { display: none; } .feed .wc.on .wc-m { display: block; } .feed .wc-m .rec, .feed .wc-m .src { display: none; } .feed .wc.open .rec, .feed .wc.open .src, .feed .wc.on .src.keep { display: block; } .feed .wc:not(.on) h4 { color: var(--text2); font-weight: 500; }
  .wline { position: absolute; inset: 0; width: 100%; height: 100%; z-index: 2; pointer-events: none; overflow: visible; } .wline .r2 { animation: wp 2.4s ease-out infinite; transform-box: fill-box; transform-origin: center; } @keyframes wp { from { transform: scale(.5); opacity: .9; } to { transform: scale(2.6); opacity: 0; } }
  .wb { display: grid; grid-template-columns: repeat(auto-fill, minmax(232px, 1fr)); gap: 10px; } .wb a { display: grid; grid-template-rows: auto 1fr auto; gap: 5px; min-height: 104px; padding: 12px 14px; border: 1px solid var(--border); border-radius: 11px; background: linear-gradient(180deg, rgba(17,22,31,.8), rgba(11,15,23,.8)); text-decoration: none; transition: border-color .15s, transform .15s; } .wb a:hover { border-color: var(--border3); transform: translateY(-1px); }
  .wb b { display: flex; justify-content: space-between; gap: 8px; align-items: baseline; font-family: var(--sans); font-size: 14.5px; font-weight: 700; color: var(--text1); } .wb b em { font-style: normal; font-family: var(--mono); font-weight: 500; font-size: 14px; font-variant-numeric: tabular-nums; } .wb b em.up { color: ${UP}; } .wb b em.dn { color: ${DOWN}; }
  .wb span { font-size: 12.5px; line-height: 1.5; color: var(--text2); } .wb small { font-size: 11px; color: var(--text4); } .wb a.quiet b { color: var(--text2); } .wb a.quiet span { color: var(--text3); }
  .wo { list-style: none; margin: 0; padding: 0; } .wo > li { display: grid; grid-template-columns: 22px minmax(0, 1fr) auto; gap: 4px 12px; padding: 13px 0; border-top: 1px solid var(--border); } .wo > li:first-child { border-top: 0; padding-top: 2px; } .wo i { font-style: normal; font-family: var(--mono); color: ${AMBER}; text-align: center; line-height: 1.5; } .wo li.usual i { color: var(--text4); }
  .wo b { display: block; font-family: var(--sans); font-weight: 600; font-size: 14.5px; line-height: 1.42; color: var(--text1); } .wo li.usual b { font-weight: 500; color: var(--text2); } .wo p { margin: 4px 0 0; font-size: 12.5px; line-height: 1.58; color: var(--text2); max-width: 92ch; } .wo p.rec { color: var(--text3); } .wo p.src { font-size: 11px; color: var(--text4); } .wo p.src a { color: var(--text3); }
  .wo .fx { font-family: var(--mono); font-size: 15px; font-variant-numeric: tabular-nums; text-align: right; white-space: nowrap; color: ${GREY}; } .wo .fx small { display: block; font-size: 10.5px; color: var(--text4); } .wo .fx.up { color: ${UP}; } .wo .fx.dn { color: ${DOWN}; } .wo svg { display: block; width: 100%; max-width: 560px; height: 46px; margin-top: 8px; }
  .wm { display: grid; gap: 7px; margin: 10px 0 4px; max-width: 700px; } .wm div { display: grid; grid-template-columns: minmax(120px, 216px) minmax(0, 1fr) 96px; gap: 12px; align-items: center; font-size: 12.5px; color: var(--text2); } .wm s { position: relative; display: block; height: 12px; text-decoration: none; } .wm s::before { content: ''; position: absolute; left: 50%; top: -3px; bottom: -3px; width: 1px; background: rgba(255,255,255,.22); } .wm s u { position: absolute; top: 0; bottom: 0; border-radius: 3px; }
  .wm em { font-style: normal; font-family: var(--mono); text-align: right; font-variant-numeric: tabular-nums; color: var(--text1); } .wm small { color: var(--text4); }
  @media (max-width: 600px) { .wo > li { grid-template-columns: 18px minmax(0, 1fr); } .wo .fx { grid-column: 2; text-align: left; } .wo .fx small { display: inline; margin-left: 8px; } .wm div { grid-template-columns: minmax(84px, 1fr) minmax(0, 1.3fr) 84px; gap: 8px; } }
  @media (prefers-reduced-motion: reduce) { .wline .r2 { animation: none; opacity: .5; } .wb a:hover { transform: none; } .wc.on .bar.go { transition: none; width: 0; } }`;
  let styled = false; const style = () => { if (styled) return; styled = true; const s = document.createElement('style'); s.textContent = CSS; document.head.appendChild(s); };

  /* ── the cases, and the ones that share a cause ── */
  let ALL = null;
  const all = () => ALL || (ALL = I.once('world_cases?select=*&order=rank.desc').then((R) => R || []));
  const name = (c) => NAME[c.ticker] || I.niceName(null, c.ticker) || c.ticker;
  const NAME = { EQNR: 'Equinor', AKRBP: 'Aker BP', VAR: 'Vår Energi', NHY: 'Hydro', YAR: 'Yara', ELK: 'Elkem', NSKOG: 'Norske Skog', BNOR: 'BlueNord', PNOR: 'Panoro', BWE: 'BW Energy', FRO: 'Frontline', HAFNI: 'Hafnia', OET: 'Okeanis', CMBTO: 'CMB.TECH', ODF: 'Odfjell', SNI: 'Stolt-Nielsen', HAUTO: 'Höegh Autoliners', WAWI: 'Wallenius W.', MPCC: 'MPC Container', HSHP: 'Himalaya',
    WILS: 'Wilson', SOMA: 'Solstad Maritime', DOFG: 'DOF', SUBC: 'Subsea 7', SEA1: 'Sea1 Offshore', EIOF: 'Eidesvik', HAVI: 'Havila Shipping', HKY: 'Havila Kystruten', ODL: 'Odfjell Drilling', BORR: 'Borr Drilling', MOWI: 'Mowi', SALM: 'SalMar', LSG: 'Lerøy', GSF: 'Grieg Seafood', BAKKA: 'Bakkafrost', AUSS: 'Austevoll', NAS: 'Norwegian', NORSE: 'Norse Atlantic', TEL: 'Telenor', GJF: 'Gjensidige', PROT: 'Protector', STB: 'Storebrand', OKEA: 'OKEA', DNO: 'DNO', TGS: 'TGS', DNB: 'DNB' };
  const keyOf = (c) => c.kind === 'price' ? 'price:' + (((c.facts || {}).parts || [])[0] || {}).label : c.kind === 'lead' || c.kind === 'well' ? c.case_id.replace(`:${c.ticker}:`, ':') : c.kind === 'war' && (c.facts || {}).card ? c.case_id.replace(`:${c.ticker}:`, ':') : c.case_id;
  function groups(R) {
    const M = new Map(); for (const c of R) { const k = keyOf(c); if (!M.has(k)) M.set(k, []); M.get(k).push(c); }
    return [...M].map(([key, L]) => {
      const c = L[0], f = c.facts || {}, n = L.length, up = c.d > 0;
      let { seen, means, worth } = c, who = L.map((x) => ({ t: x.ticker, isin: x.isin, n: name(x), d: x.d, v: x.effect != null && Math.abs(x.effect) >= .3 ? `${sg(x.effect)} %` : x.kind === 'well' && (x.facts || {}).share ? `${num(x.facts.share)} %` : x.kind === 'war' && (x.facts || {}).ships ? `${x.facts.ships.length + x.facts.quiet.length}` : '' }));
      if (c.kind === 'price') { const S = {}; for (const x of L) S[x.seen] = (S[x.seen] || 0) + 1; seen = Object.entries(S).sort((a, b) => b[1] - a[1] || b[0].length - a[0].length)[0][0];
        if (n > 1) {                                             // the same price can cost one company and help another: gas is Equinor's income and Yara's bill
          const by = [L.filter((x) => (x.effect > 0) === up), L.filter((x) => (x.effect > 0) !== up && Math.abs(x.effect || 0) >= .5)], span = (A) => { const v = A.map((x) => Math.abs(x.effect || 0)), lo = num(Math.min(...v)), hi = num(Math.max(...v)); return `${lo === hi ? hi : `${lo} to ${hi}`} %`; };
          const at = (A) => A.length > 2 ? `${['', '', '', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'][A.length] || A.length} companies` : A.map(name).join(' and '), say = (A, plus, rest) => plus ? `adds ${span(A)} to ${rest}` : `takes ${span(A)} off ${rest}`;
          means = by[1].length ? `That ${say(by[0], up, `next year’s profit at ${at(by[0])}`)} and ${say(by[1], !up, `it at ${at(by[1])}`)}, in our models.` : `That ${say(by[0], up, 'next year’s profit at these companies')}, in our models.`; worth = null; } }
      if (c.kind === 'war' && n > 1) seen = f.card;
      if (c.kind === 'well' && n > 1) { const o = L.find((x) => (x.facts || {}).operator && /is drilling/.test(x.seen)) || c; seen = o.seen.replace(/^.* has a part in /, 'A well is under way at '); worth = null; }
      const lab = c.kind === 'price' ? (f.parts[0] || {}).label : c.kind === 'lead' ? key.split(':')[1] : null, spot = lab && SPOT[lab] ? SPOT[lab] : c.lon != null ? [+c.lon, +c.lat, ZOOM[c.kind] || 6] : null;
      return { key, kind: c.kind, state: c.state, seen, means, worth, record: c.record, sure: c.sure, source: c.source, url: c.url, at: c.at, until: c.until, d: c.d, who, spot, rank: Math.max(...L.map((x) => +x.rank)), cases: L };
    }).sort((a, b) => b.rank - a.rank);
  }
  const chips = (g) => g.who.map((w) => `<a class="wc-c${w.v && g.kind !== 'well' ? (w.d > 0 ? ' up' : w.d < 0 ? ' dn' : '') : ''}" href="dossier.html?isin=${w.isin}" title="${esc(w.n)}’s dossier">${esc(w.n)}${w.v ? `<em>${w.v}</em>` : ''}</a>`).join('');
  const src = (g) => `${esc(g.source || '')}${g.at ? ' · ' + (g.kind === 'price' ? 'the past month' : g.state === 'ahead' && g.kind !== 'well' ? 'from ' + dm(g.at) : dm(g.at)) : ''}${g.url ? ` · <a href="${esc(g.url)}" target="_blank" rel="noopener">source</a>` : ''}`;
  const body = (g) => `<div class="wc-m">${[g.means, g.worth].filter(Boolean).length ? `<p>${[g.means, g.worth].filter(Boolean).map(esc).join(' ')}</p>` : ''}${g.record ? `<p class="rec">${esc(g.record)}</p>` : ''}<p class="src${g.kind === 'fleet' ? ' keep' : ''}">${src(g)}</p></div>`;
  const card = (g, i) => `<div class="wc" role="button" tabindex="0" data-i="${i}" aria-label="${esc(g.seen)}"><h4><i title="${(KIND[g.kind] || [])[1] || ''}">${(KIND[g.kind] || ['◆'])[0]}</i><span>${esc(g.seen)}</span></h4><div class="wc-w">${chips(g)}</div>${body(g)}<div class="bar"></div></div>`;

  /* ── the World page's first screen: the globe takes the tour, one case at a time, until someone takes the wheel ── */
  function pick(G) {                                            // prices and places in turn, so the tour is not five price moves
    const P = G.filter((g) => g.kind === 'price' && g.spot), X = G.filter((g) => g.kind !== 'price' && g.kind !== 'lead' && g.spot), L = G.filter((g) => g.kind === 'lead' && g.spot), out = [];
    while (out.length < CARDS && (P.length || X.length || L.length)) { const n = out.length % 2 ? X.shift() || L.shift() || P.shift() : P.shift() || X.shift() || L.shift(); out.push(n); }
    return out;
  }
  async function tour({ feed, hero, globe, still }) {
    style(); const R = (await all().catch(() => [])).filter((c) => c.state !== 'usual'), G = pick(groups(R)); if (!G.length) { feed.innerHTML = '<div class="wc"><h4><i>◆</i><span>Nothing out of the ordinary around Oslo’s companies right now.</span></h4></div>'; return 0; }
    feed.innerHTML = G.map(card).join('');
    const calm = still || matchMedia('(prefers-reduced-motion: reduce)').matches, svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg'); svg.setAttribute('class', 'wline'); svg.innerHTML = `<path fill="none" stroke="${ICE}" stroke-opacity=".55" stroke-width="1.2"/><circle class="r2" r="9" fill="none" stroke="${ICE}" stroke-width="1.6"/><circle class="r1" r="4" fill="${ICE}"/>`; hero.appendChild(svg);
    const path = svg.querySelector('path'), rings = svg.querySelectorAll('circle'), canvas = hero.querySelector('canvas'), wide = () => innerWidth > 860; let i = 0, auto = !calm, timer = 0, raf = 0, held = false, seen = 1, inView = true;
    const line = () => { raf = 0; const g = G[i], h = hero.getBoundingClientRect(), c = canvas.getBoundingClientRect(), p = g.spot && globe() && globe().point ? globe().point([g.spot[0], g.spot[1]]) : null; svg.style.display = p ? '' : 'none';
      if (p) { const x = p[0] + c.left - h.left, y = p[1] + c.top - h.top; rings.forEach((r) => { r.setAttribute('cx', x); r.setAttribute('cy', y); }); const b = feed.children[i].getBoundingClientRect(), x0 = b.right - h.left, y0 = b.top - h.top + 22; path.setAttribute('d', wide() && x > x0 + 20 ? `M${x0} ${y0} C${x0 + (x - x0) * .45} ${y0}, ${x0 + (x - x0) * .55} ${y}, ${x} ${y}` : ''); }
      if (inView && !document.hidden) raf = requestAnimationFrame(line); };
    const mark = (fly) => { [...feed.children].forEach((e, k) => { e.classList.toggle('on', k === i); const b = e.querySelector('.bar'); b.classList.remove('go'); if (k === i && auto && !held) { void b.offsetWidth; b.classList.add('go'); } }); const g = G[i]; if (fly && g.spot && globe()) globe().focus([g.spot[0], g.spot[1]], g.spot[2]); if (!wide() && fly) feed.scrollTo({ left: feed.children[i].offsetLeft - 14, behavior: calm ? 'auto' : 'smooth' }); };
    const next = () => { clearTimeout(timer); if (!auto || held || !inView || document.hidden) return; timer = setTimeout(() => { if (seen >= G.length) { auto = false; i = 0; mark(false); globe() && globe().home(); return; } i = (i + 1) % G.length; seen++; mark(true); next(); }, STAY); };
    const stop = () => { if (!auto) return; auto = false; clearTimeout(timer); mark(false); };
    feed.addEventListener('click', (e) => { const w = e.target.closest('.wc'); if (!w || e.target.closest('a')) return; auto = false; clearTimeout(timer); const k = +w.dataset.i, again = k === i; i = k; [...feed.children].forEach((e, n) => e.classList.toggle('open', n === k && !(again && e.classList.contains('open')))); mark(true); });
    feed.addEventListener('keydown', (e) => { if ((e.key === 'Enter' || e.key === ' ') && e.target.classList.contains('wc')) { e.preventDefault(); e.target.click(); } });
    feed.addEventListener('pointerenter', () => { held = true; clearTimeout(timer); mark(false); }); feed.addEventListener('pointerleave', () => { held = false; if (auto) { mark(false); next(); } });
    for (const ev of ['pointerdown', 'wheel', 'keydown']) canvas.addEventListener(ev, stop, { passive: true });
    if ('IntersectionObserver' in window) new IntersectionObserver((es) => { for (const e of es) inView = e.isIntersecting; if (inView) { if (!raf) raf = requestAnimationFrame(line); next(); } }, { rootMargin: '40px' }).observe(hero);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) { if (!raf) raf = requestAnimationFrame(line); next(); } });
    mark(!calm); if (!raf) raf = requestAnimationFrame(line); next(); Watch.state = { G, get i() { return i; }, get auto() { return auto; }, go: (k) => { auto = false; i = k; mark(true); } }; return G.length;
  }

  /* ── a tile a company ── */
  async function board(el) {
    style(); const R = await all().catch(() => []); if (!R.length) { el.innerHTML = '<div class="empty">Nothing to show right now.</div>'; return 0; }
    const M = new Map(); for (const c of R) { if (!M.has(c.ticker)) M.set(c.ticker, []); M.get(c.ticker).push(c); }
    const L = [...M.values()].sort((a, b) => b[0].rank - a[0].rank);
    el.innerHTML = `<div class="wb">${L.map((C) => { const c = C[0], more = C.length - 1, q = c.state === 'usual'; return `<a href="dossier.html?isin=${c.isin}#secPhys" class="${q ? 'quiet' : ''}"><b>${esc(name(c))}${c.effect != null && Math.abs(c.effect) >= .3 ? `<em class="${c.effect > 0 ? 'up' : 'dn'}">${sg(c.effect)} %</em>` : ''}</b><span>${esc((c.facts || {}).short || c.seen)}</span><small>${(KIND[c.kind] || ['', c.kind])[1]}${c.kind === 'fleet' ? ', powered by Global Fishing Watch' : ''}${more ? ` · ${more} more` : ''}</small></a>`; }).join('')}</div>`;
    return L.length;
  }
  /* what became of the ones with a direction: right or wrong after five days, against companies of the same size */
  async function record(el) {
    const R = await I.once('world_case_graded?select=kind,five,twenty,session').catch(() => null) || [], F = R.filter((r) => r.five != null), first = R.map((r) => r.session).sort()[0]; if (!R.length) return;
    el.textContent = F.length < 10 ? `Every case with a direction is frozen the day it appears and graded against companies of the same size: ${R.length} so far, since ${dm(first + 'T12:00:00Z')}. ${F.length ? `${F.length} have been graded; too few to say anything.` : 'The first grades come after five trading days.'}`
      : `Of ${F.length} cases graded so far, ${num(100 * F.filter((r) => +r.five > 0).length / F.length)} % went the way they pointed over five days, against companies of the same size. Half is what chance gives.`;
  }

  /* ── one company ── */
  const spark = (S, unit) => { if (!S || S.length < 8) return ''; const v = S.map((x) => +x[1]), lo = Math.min(...v), hi = Math.max(...v), X = (i) => 2 + 516 * i / (v.length - 1), Y = (y) => 40 - 34 * (y - lo) / (hi - lo || 1); return `<svg viewBox="0 0 560 46" preserveAspectRatio="none" role="img" aria-label="${esc(unit || '')}, ${num(lo)} to ${num(hi)}"><path d="${v.map((y, i) => (i ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(y).toFixed(1)).join('')}" fill="none" stroke="${ICE}" stroke-width="1.6" vector-effect="non-scaling-stroke"/></svg><p class="src">${esc(unit || '')}, ${dm(S[0][0] + 'T12:00:00Z')} to ${dm(S[S.length - 1][0] + 'T12:00:00Z')}: between ${num(lo)} and ${num(hi)}</p>`; };
  const when = (p) => p.when ? { label: `${p.label} ${p.when}` } : {}, bars = (P, fmt) => { const top = Math.max(...P.map((p) => Math.abs(p.v)), 1e-9); return `<div class="wm">${P.map((p) => `<div><span>${esc(p.label[0].toUpperCase() + p.label.slice(1))} <small>${p.chg}</small></span><s><u style="${p.v >= 0 ? 'left:50%' : `right:50%`};width:${(49 * Math.abs(p.v) / top).toFixed(1)}%;background:${p.v >= 0 ? UP : DOWN}"></u></s><em>${fmt(p.v)}</em></div>`).join('')}</div>`; };
  const chg = (p) => p.pp ? `${sg(p.chg, 2)} pts` : Math.abs(p.chg) < .5 ? 'unchanged' : `${sg(p.chg)} %`;
  async function company(isin, el) {
    style(); const C = (await all().catch(() => [])).filter((c) => c.isin === isin); if (!C.length) { el.innerHTML = ''; return 0; }
    const told = new Set(), once = (t) => t && !told.has(t) && told.add(t) ? `<p class="rec">${esc(t)}</p>` : '';      // what such things have done before: said once, not under every well
    el.innerHTML = `<ul class="wo">${C.map((c) => { const f = c.facts || {}, big = c.effect != null && Math.abs(c.effect) >= .3; return `<li class="${c.state}"><i title="${(KIND[c.kind] || [])[1] || ''}">${(KIND[c.kind] || ['◆'])[0]}</i><div><b>${esc(c.seen)}</b>${c.means || c.worth ? `<p>${[c.means, c.worth].filter(Boolean).map(esc).join(' ')}</p>` : ''}${c.kind === 'price' && (f.parts || []).length > 1 ? bars(f.parts.filter((p) => Math.abs(p.eff) >= .1).map((p) => ({ label: p.label, ...when(p), chg: chg(p), v: p.eff })), (v) => `${sg(v, 1)} %`) : ''}${spark(f.series, f.unit)}${once(c.record)}<p class="src">${src(c)}</p></div><div class="fx${big ? (c.effect > 0 ? ' up' : ' dn') : ''}">${big ? `${sg(c.effect)} %<small>next year’s profit</small>` : c.sure === 'on trial' ? '<small>on trial</small>' : ''}</div></li>`; }).join('')}</ul>`;
    return C.length;
  }

  /* ── a set of companies: what the past month's prices did to their profits, driver by driver, without a slider ── */
  async function month(rows) {
    const C = (await all().catch(() => [])).filter((c) => c.kind === 'price'), by = new Map(C.map((c) => [c.isin, c])), P = new Map(); let base = 0, sum = 0;
    for (const r of rows) { base += Math.max(0, r.base || 0); const c = by.get(r.isin); if (!c || !(r.base > 0)) continue; for (const p of c.facts.parts || []) { const v = r.base * p.eff / 100, x = P.get(p.label) || { label: p.label, ...when(p), chg: chg(p), v: 0, who: [] }; x.v += v; x.who.push(name(c)); P.set(p.label, x); sum += v; } }
    return { base, sum, parts: [...P.values()].sort((a, b) => Math.abs(b.v) - Math.abs(a.v)), cases: (await all().catch(() => [])).filter((c) => c.kind !== 'price' && c.state !== 'usual' && rows.some((r) => r.isin === c.isin)) };
  }
  const Watch = window.Watch = { all, groups, tour, board, record, company, month, bars, chg, style, KIND, state: null };
})();
