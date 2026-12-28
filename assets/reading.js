/* reading.js — one reading per company, the same on every page (2026-12-28; ENEXT worldintel/reading.py, docs/reading.md). Three questions:
     the next report   our forecast of it against the analysts (green, grey, red), an ordinary report day, the warning signs on trial
     a normal year     what the share pays a buyer a year, on a ruler against the ordinary pay for owning shares. Always blue: it is not a second
                       traffic light, so the two can never seem to give opposite verdicts
     around it         facts, no colours and no verdict
   The words and the sentence come ready from api.company_reading, so nothing on the site says it differently.
     Reading.all() → Promise<Map isin → row>   ·   Reading.one(isin)   ·   Reading.strip(row, { links, small })   ·   Reading.tone(row)   ·   Reading.mini(row)
     Reading.season(map) → { list, end, good, weak, even, none } */
(function () {
  'use strict';
  const I = window.INTEL, esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const num = (v, dp = 1) => (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const day = (iso) => new Date(iso + 'T12:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }), today = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date());
  const TONE = { good: '#43e097', even: '#a4adbf', weak: '#f06060', none: '#5f6a80' }, ICE = '#4fc3f7';
  const CSS = `
  .rdg { margin: 18px 0 22px; } .rdg-say { font-family: var(--sans); font-size: 19px; line-height: 1.5; color: var(--text1); max-width: 78ch; margin: 0 0 16px; letter-spacing: -.005em; } .rdg.s .rdg-say { font-size: 15.5px; margin-bottom: 12px; }
  .rdg-g { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; } .rdg.s .rdg-g { grid-template-columns: minmax(0, 1fr); gap: 10px; }
  .rdg-c { display: flex; flex-direction: column; min-width: 0; padding: 15px 18px 16px; border: 1px solid var(--border2); border-radius: 14px; background: linear-gradient(180deg, rgba(17,22,31,.92), rgba(11,15,23,.92)); color: var(--text2); text-decoration: none; transition: border-color .15s; } a.rdg-c:hover { border-color: var(--border3); }
  .rdg-c h3 { display: flex; justify-content: space-between; align-items: baseline; gap: 10px; margin: 0 0 8px; font-family: var(--sans); font-size: 14.5px; font-weight: 700; color: var(--text1); } .rdg-c h3 small { font-family: var(--mono); font-size: 11px; font-weight: 400; color: var(--text3); text-align: right; }
  .rdg-c svg { display: block; width: 100%; height: auto; overflow: visible; } .rdg-c svg text { font-family: var(--mono); } .rdg-c .ga { max-width: 210px; margin: 0 auto 6px; width: 100%; } .rdg-c .ru { margin: 14px 0 8px; } .rdg.s .rdg-c .ga { max-width: 170px; }
  .rdg-c b { display: block; font-size: 14px; font-weight: 600; line-height: 1.45; color: var(--text1); } .rdg-c p { margin: 5px 0 0; font-size: 12.5px; line-height: 1.55; color: var(--text3); }
  .rdg-l { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; margin-top: auto; padding-top: 11px; font-size: 12px; color: var(--text3); } .rdg-l i { width: 9px; height: 9px; border-radius: 50%; border: 1px solid var(--border3); } .rdg-l i.on { background: ${TONE.weak}; border-color: ${TONE.weak}; box-shadow: 0 0 8px rgba(240,96,96,.6); }
  .rdg-a { list-style: none; margin: 2px 0 0; padding: 0; } .rdg-a li { display: grid; grid-template-columns: 16px minmax(0, 1fr); gap: 8px; padding: 9px 0; border-top: 1px solid var(--border); font-size: 13px; line-height: 1.5; color: var(--text2); } .rdg-a li:first-child { border-top: 0; } .rdg-a li i { font-style: normal; font-family: var(--mono); color: var(--text3); }
  .rdg-m { display: inline-flex; align-items: center; gap: 6px; white-space: nowrap; } .rdg-m i { width: 8px; height: 8px; border-radius: 50%; }
  @media (max-width: 900px) { .rdg-g { grid-template-columns: minmax(0, 1fr); } .rdg-say { font-size: 17px; } }`;
  let styled = false; const style = () => { if (styled) return; styled = true; const s = document.createElement('style'); s.textContent = CSS; document.head.appendChild(s); };

  const COLS = 'select=isin,ticker,report,normal,around,say,clash,facts'; let ALL = null;
  const all = () => ALL || (ALL = I.once(`company_reading?${COLS}`).then((R) => new Map((R || []).map((r) => [r.isin, r]))));
  const one = (isin) => ALL ? ALL.then((M) => M.get(isin) || null) : I.once(`company_reading?isin=eq.${encodeURIComponent(isin)}&${COLS}`).then((R) => (R && R[0]) || null);
  const tone = (r) => TONE[(r && r.report && r.report.code) || 'none'];

  function gauge(p, col) {
    const A = (x) => Math.PI * (1 - x), P = (x, r) => `${(100 + r * Math.cos(A(x))).toFixed(1)} ${(96 - r * Math.sin(A(x))).toFixed(1)}`, arc = (a, b) => `M${P(a, 78)} A78 78 0 0 1 ${P(b, 78)}`;
    if (p == null) return `<svg class="ga" viewBox="0 0 200 108" aria-hidden="true"><path d="${arc(0, 1)}" fill="none" stroke="#1b2432" stroke-width="12" stroke-linecap="round" stroke-dasharray="2 9"/></svg>`;
    const x = p / 100; return `<svg class="ga" viewBox="0 0 200 116" role="img" aria-label="${p} per cent chance of beating the analysts"><path d="${arc(0, 1)}" fill="none" stroke="#1b2432" stroke-width="12" stroke-linecap="round"/><path d="${arc(Math.min(x, .5), Math.max(x, .5))}" fill="none" stroke="${col}" stroke-width="12" style="filter:drop-shadow(0 0 6px ${col}66)"/><path d="M${P(.5, 69)} L${P(.5, 88)}" stroke="rgba(255,255,255,.5)" stroke-width="1.4"/><circle cx="${P(x, 78).split(' ')[0]}" cy="${P(x, 78).split(' ')[1]}" r="7.5" fill="#fff"/><text x="100" y="90" text-anchor="middle" font-size="38" font-weight="700" fill="var(--text1)">${p}<tspan font-size="19" fill="var(--text2)"> %</tspan></text><text x="22" y="115" text-anchor="middle" font-size="10.5" fill="var(--text3)">miss</text><text x="178" y="115" text-anchor="middle" font-size="10.5" fill="var(--text3)">beat</text></svg>`;
  }
  function ruler(n) {
    const lo = Math.min(0, Math.floor(Math.min(n.pay, n.today ?? n.pay) / 5) * 5), hi = Math.max(20, Math.ceil(Math.max(n.pay, n.today ?? 0) / 5) * 5), top = Math.min(hi, 40), X = (v) => 10 + 280 * (Math.max(lo, Math.min(top, v)) - lo) / (top - lo), x = X(n.pay), o = X(n.ordinary); let s = '';
    for (let v = lo; v <= top; v += (top - lo) > 30 ? 10 : 5) s += `<line x1="${X(v)}" x2="${X(v)}" y1="38" y2="43" stroke="rgba(255,255,255,.22)"/><text x="${X(v)}" y="56" text-anchor="middle" font-size="10" fill="var(--text3)">${num(v, 0)}${v === lo || v + 5 > top ? ' %' : ''}</text>`;
    const near = Math.abs(x - o) < 66; return `<svg class="ru" viewBox="0 0 300 ${near ? 74 : 62}" role="img" aria-label="${num(n.pay)} per cent a year, against an ordinary ${num(n.ordinary)}"><line x1="10" x2="290" y1="34" y2="34" stroke="#1b2432" stroke-width="8" stroke-linecap="round"/><line x1="${Math.min(X(Math.max(lo, 0)), x)}" x2="${Math.max(X(Math.max(lo, 0)), x)}" y1="34" y2="34" stroke="${ICE}" stroke-width="8" stroke-linecap="round" style="filter:drop-shadow(0 0 6px ${ICE}66)"/>${s}
      <line x1="${o}" x2="${o}" y1="${near ? 24 : 20}" y2="46" stroke="#fff" stroke-opacity=".75" stroke-width="1.6" stroke-dasharray="3 2"/><text x="${o}" y="${near ? 71 : 14}" text-anchor="middle" font-size="10.5" fill="var(--text2)">ordinary ${num(n.ordinary, 0)} %</text><circle cx="${x}" cy="34" r="8" fill="#fff"/><text x="${Math.max(24, Math.min(276, x))}" y="${near ? 17 : 17}" text-anchor="middle" font-size="16" font-weight="700" fill="var(--text1)">${num(n.pay)} %</text></svg>`;
  }

  function strip(r, o = {}) {
    if (!r) return ''; style(); const p = r.report, n = r.normal, A = r.around || [], tag = o.links ? 'a' : 'div', to = (h) => o.links ? ` href="${h}"` : '', left = p.date ? Math.round((Date.parse(p.date) - Date.parse(today())) / 864e5) : null;
    const when = p.date ? `${day(p.date)}${left > 0 ? `, in ${left} day${left === 1 ? '' : 's'}` : left === 0 ? ', today' : ''}` : 'no date yet', cap = (s) => s[0].toUpperCase() + s.slice(1);
    const lamps = p.signs == null ? (left > 35 ? 'Warning signs are read from five weeks before' : '') : `${[0, 1, 2].map((k) => `<i class="${k < p.signs ? 'on' : ''}"></i>`).join('')}<span>${p.signs ? `${cap(p.which.join(', '))}. ${p.signs} of 3 warning signs, on trial` : 'None of 3 warning signs, on trial'}</span>`;
    return `<div class="rdg${o.small ? ' s' : ''}">${o.say === false ? '' : `<p class="rdg-say">${esc(r.say)}</p>`}<div class="rdg-g">
      <${tag} class="rdg-c"${to('#secExpect')}><h3>The next report <small>${when}</small></h3>${gauge(p.chance, tone(r))}<b>${cap(esc(p.word))}</b><p>${p.move ? `An ordinary report day moves the share ${num(p.move)} % either way, and which way can’t be told beforehand.` : 'It has reported too few times to say what an ordinary report day is.'}</p>${lamps ? `<div class="rdg-l">${lamps}</div>` : ''}</${tag}>
      <${tag} class="rdg-c"${to('#secLong')}><h3>A normal year <small>once profits have settled</small></h3>${n.pay == null ? `<p>${cap(esc(n.word))}.</p>` : `${ruler(n)}<b>${n.code === 'loss' ? 'An ordinary year has been a loss' : `Pays a buyer ${num(n.pay)} % a year`}</b><p>${n.code === 'loss' ? 'The price counts on something new.' : cap(esc(n.word)) + '.'}${n.today != null && Math.abs(n.today - n.pay) >= .5 ? ` If ${n.how === 'normal prices' ? 'next year' : 'today'}’s profits lasted: ${num(n.today)} %.` : ''}</p>`}</${tag}>
      <${tag} class="rdg-c"${to('#secFlow')}><h3>Around it <small>facts, not a verdict</small></h3>${A.length ? `<ul class="rdg-a">${A.map((a) => `<li><i>${a.d > 0 ? '↑' : a.d < 0 ? '↓' : '·'}</i><span>${esc(a.t)}</span></li>`).join('')}</ul>` : '<p>Nothing out of the ordinary: no large insider trades, short positions or changes in the estimates.</p>'}</${tag}></div></div>`;
  }
  const mini = (r) => { if (!r) return ''; style(); const p = r.report, n = r.normal; return `<span class="rdg-m"><i style="background:${tone(r)}"></i>${p.chance == null ? 'no analysts' : `${p.chance} % to beat`}${n.pay == null ? '' : ` · pays ${num(n.pay)} %`}</span>`; };
  /* "This season", the same everywhere: every report dated from today to the day nearly all (98.5 %) of the next hundred days' reports are in */
  function season(M) {
    const t = today(), far = new Date(Date.parse(t) + 100 * 864e5).toISOString().slice(0, 10), L = [...M.values()].filter((r) => r.report.date && r.report.date >= t && r.report.date <= far).sort((a, b) => a.report.date < b.report.date ? -1 : 1), end = L.length ? L[Math.floor(L.length * .985)].report.date : t, list = L.filter((r) => r.report.date <= end), n = (c) => list.filter((r) => r.report.code === c).length;
    return { list, end, good: n('good'), weak: n('weak'), even: n('even'), none: n('none') };
  }
  window.Reading = { all, one, strip, tone, mini, season, TONE };
})();
