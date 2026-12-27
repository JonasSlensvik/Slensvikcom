/* radar-season.js — the season's skyline on the radar (2026-12-27): every report on the filed calendars from today to the end of the
   season. A tower per report day, a block per company, the block's height by the square root of its market value, the largest at
   the foot. The shaded part is the radar's window (35 days from the last session): what has entered it carries risk points.
   Colour by earnings risk (red by points; grey until the window reaches it) or by our nowcast against the analysts (blue above,
   orange below; only companies with a card). Days without reports are drawn narrow, so January doesn't push February off the page.
   Phones get the same thing lying down: a row per day.
   Reads INTEL.overview() (next report, market value), api.report_radar, api.nowcast_latest. A block opens the report drawer when
   the company is on the radar, else its dossier. The five-week calendar stays below, folded while it is nearly empty. */
(function () {
  'use strict';
  const el = document.getElementById('skyline'), I = window.INTEL; if (!el || !I) return;
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 0) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 1) => (+v > 0 ? '+' : +v < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const dn = (s) => Math.floor(Date.parse(String(s).slice(0, 10) + 'T00:00:00Z') / 864e5), iso = (n) => new Date(n * 864e5).toISOString().slice(0, 10), wd = (n) => new Date(n * 864e5).getUTCDay();
  const day = (n, o) => new Date(n * 864e5).toLocaleDateString('en-GB', Object.assign({ timeZone: 'UTC' }, o));
  const LONG = { weekday: 'long', day: 'numeric', month: 'long' }, WINDOW = 35, AHEAD = 100;
  const S = { days: [], mode: 'risk', last: 0 };

  const CSS = `
  .sk { position: relative; margin-bottom: 18px; } .sk-say { font-family: var(--sans); font-size: 17px; line-height: 1.5; color: var(--text2); max-width: 84ch; margin: 0 0 14px; } .sk-say b { color: var(--text1); font-weight: 600; } .sk-say em { font-style: normal; color: var(--amber); font-weight: 600; }
  .sk-bar { display: flex; flex-wrap: wrap; gap: 8px 22px; align-items: center; margin-bottom: 8px; font-size: 11px; color: var(--text3); } .sk-seg { display: inline-flex; border: 1px solid var(--border2); border-radius: 8px; padding: 2px; background: rgba(11,15,23,.7); }
  .sk-seg button { font-family: var(--mono); font-size: 11.5px; color: var(--text2); background: transparent; border: 0; border-radius: 6px; padding: 7px 12px; cursor: pointer; } .sk-seg button[aria-pressed="true"] { background: var(--amber); color: #14100a; font-weight: 600; } .sk-seg button:focus-visible, .sk .bk:focus-visible, .sk-rowb a:focus-visible { outline: 2px solid var(--ice); outline-offset: 1px; }
  .sk-key { display: inline-flex; flex-wrap: wrap; gap: 5px 16px; } .sk-key i { display: inline-block; width: 11px; height: 11px; border-radius: 2px; margin-right: 6px; vertical-align: -1px; }
  .sk-plot { position: relative; } .sk-plot svg { display: block; width: 100%; height: auto; overflow: visible; } .sk .bk { cursor: pointer; } .sk .bk rect { transition: filter .12s; } .sk .bk:hover rect { filter: brightness(1.35); }
  .sk text { font-family: var(--mono); } .sk .tk { font-size: 9px; font-weight: 600; pointer-events: none; } .sk .ax { font-size: 10px; fill: var(--text3); } .sk .mo { font-family: var(--sans); font-size: 13px; font-weight: 700; fill: var(--text2); } .sk .ct { font-size: 10.5px; font-weight: 600; fill: var(--text2); } .sk .wl { font-size: 10.5px; fill: var(--amber); }
  .sk-tip { position: absolute; z-index: 6; pointer-events: none; background: rgba(9,13,21,.97); border: 1px solid var(--border2); border-radius: 8px; padding: 9px 12px; font-family: var(--mono); font-size: 11.5px; line-height: 1.55; color: var(--text2); white-space: nowrap; box-shadow: 0 12px 34px rgba(0,0,0,.5); } .sk-tip[hidden] { display: none; } .sk-tip b { color: var(--text1); font-size: 13px; }
  .sk-row { display: grid; grid-template-columns: 74px minmax(0, 1fr); gap: 10px; padding: 7px 0; border-top: 1px solid var(--border); align-items: center; } .sk-row > span { font-family: var(--mono); font-size: 11px; color: var(--text3); } .sk-row > span b { display: block; color: var(--text1); font-size: 13px; font-weight: 600; }
  .sk-rowb { display: flex; flex-wrap: wrap; gap: 2px; } .sk-rowb a { min-width: 7px; height: 24px; border-radius: 3px; display: inline-flex; align-items: center; justify-content: center; overflow: hidden; font-family: var(--mono); font-size: 10px; font-weight: 600; text-decoration: none; } .sk-win { font-family: var(--mono); font-size: 11px; color: var(--amber); padding: 7px 0; border-top: 1px dashed rgba(245,166,35,.6); }
  @media (max-width: 700px) { .sk-say { font-size: 15.5px; } }`;

  // earnings risk: red by points, steel once inside the window, a dimmer steel before the radar has looked at it
  function paint(c) {
    if (S.mode === 'now') return !fin(c.now) ? ['#232b3a', '#7d889f'] : Math.abs(c.now) < 2 ? ['#5f6a80', '#0b0f17'] : c.now > 0 ? [c.now > 10 ? '#4fb8e6' : '#23a2d5', '#06121a'] : [c.now < -10 ? '#f0a030' : '#cb7f00', '#170d00'];
    return c.pts > 0 ? [['#a5484a', '#d95656', '#ff6b6b'][Math.min(c.pts, 3) - 1], '#1a0606'] : c.inWin ? ['#8a96ae', '#0b0f17'] : ['#3b465c', '#d5dcea'];
  }
  const href = (c) => 'dossier.html?isin=' + encodeURIComponent(c.isin);
  const lineOf = (c) => `${c.pts > 0 ? `${c.pts} risk point${c.pts > 1 ? 's' : ''}` : c.inWin ? 'no risk points' : `enters the radar ${day(Math.max(c.d - WINDOW, S.last + 1), { day: 'numeric', month: 'short' })}`}${fin(c.now) ? ` · our ${c.q} EPS ${sg(c.now)} % on the analysts` : ''}`;

  function towers() {
    const box = el.querySelector('.sk-plot'), W = Math.max(720, box.clientWidth), H = 330, top = 26, base = H - 44, plot = base - top;
    const A = []; for (let d = S.first; d <= S.end; d++) if (wd(d) % 6) A.push({ d, c: (S.by.get(d) || []) });
    const thin = 6, full = A.filter((x) => x.c.length).length, cw = (W - (A.length - full) * thin) / full, gap = Math.min(5, cw * 0.14);
    let x = 0; for (const a of A) { a.x = x; a.w = a.c.length ? cw : thin; x += a.w; }
    const hOf = (m, k) => Math.max(3, k * Math.sqrt(m)), tall = (k) => Math.max(...A.map((a) => a.c.reduce((t, c) => t + hOf(c.m, k) + 1.5, 0)));
    let lo = 0.001, hi = 3; for (let i = 0; i < 40; i++) { const m = (lo + hi) / 2; if (tall(m) > plot) hi = m; else lo = m; } const k = lo;
    let s = `<svg viewBox="0 0 ${W} ${H}" role="group" aria-label="Reports by day, one block a company">`;
    const inW = A.filter((a) => a.d <= S.last + WINDOW), wx = inW.length ? inW[inW.length - 1].x + inW[inW.length - 1].w : 0;
    if (wx > 0) s += `<defs><linearGradient id="skW" x1="0" x2="1"><stop offset="0" stop-color="#f5a623" stop-opacity=".02"/><stop offset="1" stop-color="#f5a623" stop-opacity=".13"/></linearGradient></defs><rect x="0" y="8" width="${wx}" height="${base - 8}" fill="url(#skW)"/><line x1="${wx}" x2="${wx}" y1="8" y2="${base}" stroke="#f5a623" stroke-width="1.5" stroke-dasharray="4 4"/><text x="${wx > 190 ? wx - 8 : wx + 8}" y="19" text-anchor="${wx > 190 ? 'end' : 'start'}" class="wl">the radar’s window, 35 days ${wx > 190 ? '→' : ''}</text>`;
    let mo = '';
    for (const a of A) {
      let y = base; const m = day(a.d, { month: 'long' });
      if (m !== mo) {                                  // a month squeezed narrower than its name goes without one
        const next = A.find((b) => b.d > a.d && day(b.d, { month: 'long' }) !== m), room = (next ? next.x : W) - a.x; mo = m;
        s += `<line x1="${a.x}" x2="${a.x}" y1="${base}" y2="${H - 6}" stroke="rgba(255,255,255,.16)"/>${room > m.length * 8.5 + 8 ? `<text x="${a.x + 5}" y="${H - 8}" class="mo">${m}</text>` : ''}`;
      }
      if (!a.c.length) continue;
      s += `<text x="${a.x + a.w / 2}" y="${base + 14}" text-anchor="middle" class="ax">${day(a.d, { day: 'numeric' })}</text>`;
      for (const c of a.c) {
        const h = hOf(c.m, k), [bg, fg] = paint(c), w = a.w - gap, fs = Math.min(10.5, (w - 3) / c.t.length / 0.61); y -= h + 1.5;
        s += `<a class="bk" href="${href(c)}" data-i="${c.isin}" aria-label="${esc(c.t)}, ${day(a.d, LONG)}"><rect x="${(a.x + gap / 2).toFixed(1)}" y="${y.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" rx="${Math.min(2.5, h / 2.4).toFixed(1)}" fill="${bg}"/>${h >= 11 && fs >= 7.4 ? `<text x="${(a.x + a.w / 2).toFixed(1)}" y="${(y + h / 2 + 3.2).toFixed(1)}" text-anchor="middle" class="tk" style="font-size:${fs.toFixed(1)}px" fill="${fg}">${esc(c.t)}</text>` : ''}</a>`;
      }
      if (a.c.length >= 5) s += `<text x="${a.x + a.w / 2}" y="${(y - 6).toFixed(1)}" text-anchor="middle" class="ct">${a.c.length}</text>`;
    }
    box.innerHTML = s + `<line x1="0" x2="${W}" y1="${base}" y2="${base}" stroke="rgba(255,255,255,.22)"/></svg><div class="sk-tip" hidden></div>`;
    const tip = box.querySelector('.sk-tip'), svg = box.querySelector('svg');
    const show = (a) => { const c = S.all.get(a.dataset.i), r = a.getBoundingClientRect(), b = box.getBoundingClientRect();
      tip.innerHTML = `<b>${esc(c.t)}</b> ${esc(I.niceName(c.name, c.t))}<br>${day(c.d, LONG)} · ${c.m >= 1000 ? num(c.m / 1000, c.m >= 1e5 ? 0 : 1) + ' bn NOK' : num(c.m) + ' m NOK'}<br>${lineOf(c)}`; tip.hidden = false;
      const x0 = r.left - b.left + r.width / 2; tip.style.left = Math.max(0, Math.min(b.width - tip.offsetWidth, x0 - tip.offsetWidth / 2)) + 'px'; tip.style.top = Math.max(-34, r.top - b.top - tip.offsetHeight - 8) + 'px'; };
    svg.addEventListener('pointerover', (e) => { const a = e.target.closest('.bk'); if (a) show(a); else tip.hidden = true; }); svg.addEventListener('pointerleave', () => { tip.hidden = true; });
    svg.addEventListener('focusin', (e) => { const a = e.target.closest('.bk'); if (a) show(a); }); svg.addEventListener('focusout', () => { tip.hidden = true; });
  }
  function rowsView() {
    const box = el.querySelector('.sk-plot'), W = box.clientWidth - 84, big = Math.sqrt(Math.max(...[...S.all.values()].map((c) => c.m))), D = [...S.by.keys()].sort((a, b) => a - b); let s = '', done = false;
    for (const d of D) {
      if (!done && d > S.last + WINDOW) { s += '<div class="sk-win">↑ inside the radar’s 35 days · still ahead of it ↓</div>'; done = true; }
      s += `<div class="sk-row"><span><b>${day(d, { day: 'numeric', month: 'short' })}</b>${S.by.get(d).length} report${S.by.get(d).length > 1 ? 's' : ''}</span><div class="sk-rowb">${S.by.get(d).map((c) => { const w = Math.max(7, Math.sqrt(c.m) / big * W * 0.42), [bg, fg] = paint(c); return `<a href="${href(c)}" data-i="${c.isin}" style="width:${w.toFixed(0)}px;background:${bg};color:${fg}" aria-label="${esc(c.t)}, ${day(d, LONG)}">${w >= c.t.length * 6.2 + 4 ? esc(c.t) : ''}</a>`; }).join('')}</div></div>`;
    }
    box.innerHTML = s;
  }
  const draw = () => (el.clientWidth < 700 ? rowsView : towers)();

  function key() {
    const sw = (c, t) => `<span><i style="background:${c}"></i>${t}</span>`;
    return S.mode === 'now' ? sw('#23a2d5', 'our nowcast above the analysts') + sw('#cb7f00', 'below') + sw('#5f6a80', 'within 2 %') + sw('#232b3a', 'no card')
      : sw('#d95656', 'earnings-risk points, brighter for more') + sw('#8a96ae', 'on the radar, no points') + sw('#3b465c', 'not on it yet');
  }
  function say() {
    const n = S.all.size, D = [...S.by].sort((a, b) => b[1].length - a[1].length)[0], win = [...S.all.values()].filter((c) => c.inWin), fl = win.filter((c) => c.pts > 0), tot = S.total;
    const share = D[1].reduce((t, c) => t + c.m, 0) / tot * 100, next = [...S.by].filter(([d, a]) => d > S.last + WINDOW && a.reduce((t, c) => t + c.m, 0) > tot * 0.05).sort((a, b) => a[0] - b[0])[0];
    return `<b>${n}</b> companies report by ${day(S.end, { day: 'numeric', month: 'long' })}. The tallest day is ${day(D[0], LONG)}: <b>${D[1].length}</b> reports, ${num(share)} % of the exchange’s value. The radar has <b>${win.length}</b> in its window${fl.length ? `, ${fl.length} flagged` : ''}` +
      (next ? `; it reaches the first heavy day, ${day(next[0], { day: 'numeric', month: 'long' })} with ${next[1].slice(0, 3).map((c) => `<em>${esc(c.t)}</em>`).join(', ')}, on ${day(next[0] - WINDOW, { day: 'numeric', month: 'long' })}.` : '.');
  }

  Promise.all([I.overview(), I.once('report_radar?select=isin,risk_points,risk_flags,exp_move,report_date'), I.once('nowcast_latest?variant=eq.guided&surprise_pct=not.is.null&select=isin,period,fiscal_year,surprise_pct,asof_date')]).then(([rows, radar, now]) => {
    if (!rows) return;
    const today = dn(new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date()));
    S.last = dn(rows.map((r) => r.price_date).filter(Boolean).sort().pop());
    const R = new Map((radar || []).map((r) => [r.isin, r])), N = new Map();
    for (const q of (now || []).filter((x) => today - dn(x.asof_date) <= 4)) { const o = N.get(q.isin), k = q.fiscal_year * 10 + +String(q.period).slice(1); if (!o || k < o.k) N.set(q.isin, { k, v: +q.surprise_pct, q: q.period }); }
    S.total = rows.reduce((t, r) => t + (+r.mcap_mnok || 0), 0);
    const L = rows.filter((r) => r.next_report && +r.mcap_mnok > 0).map((r) => { const w = R.get(r.isin), n = N.get(r.isin); return { isin: r.isin, t: r.ticker, name: r.name, m: +r.mcap_mnok, d: dn(w ? w.report_date : r.next_report), pts: w ? +w.risk_points : 0, inWin: !!w, now: n ? n.v : null, q: n ? n.q : '' }; }).filter((c) => c.d >= today && c.d <= today + AHEAD).sort((a, b) => a.d - b.d);
    if (L.length < 5) return;
    S.first = today; S.end = L[Math.floor(L.length * 0.985)].d; S.by = new Map(); S.all = new Map();
    for (const c of L) if (c.d <= S.end) { if (!S.by.has(c.d)) S.by.set(c.d, []); S.by.get(c.d).push(c); S.all.set(c.isin, c); }
    for (const a of S.by.values()) a.sort((x, y) => y.m - x.m);
    const st = document.createElement('style'); st.textContent = CSS; document.head.appendChild(st);
    el.innerHTML = `<p class="sk-say">${say()}</p><div class="sk-bar"><div class="sk-seg" role="group" aria-label="Colour the companies by"><button type="button" data-m="risk" aria-pressed="true">Earnings risk</button><button type="button" data-m="now" aria-pressed="false">Our nowcast</button></div><span class="sk-key">${key()}</span></div><div class="sk-plot"></div>`;
    el.hidden = false; draw();
    // nearly empty, the five-week calendar says less than the skyline: fold it until the season fills it
    const cal = document.getElementById('calFold'); if (cal) cal.open = [...S.all.values()].filter((c) => c.inWin).length >= 12;
    el.addEventListener('click', (e) => {
      const m = e.target.closest('[data-m]'), a = e.target.closest('[data-i]');
      if (m) { S.mode = m.dataset.m; el.querySelectorAll('[data-m]').forEach((b) => b.setAttribute('aria-pressed', String(b === m))); el.querySelector('.sk-key').innerHTML = key(); draw(); }
      else if (a && S.all.get(a.dataset.i).inWin && typeof openReport === 'function' && !(e.metaKey || e.ctrlKey)) { e.preventDefault(); openReport(a.dataset.i); }
    });
    let w = innerWidth, t = null; addEventListener('resize', () => { if (innerWidth === w) return; w = innerWidth; clearTimeout(t); t = setTimeout(draw, 150); });
  }).catch((e) => console.error('radar-season', e));
})();
