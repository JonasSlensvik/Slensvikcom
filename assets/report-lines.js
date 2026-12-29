/* report-lines.js — the next report, line by line (2026-12-29; ENEXT docs/lines.md).
     api.report_lines_latest   what each division or cost has to deliver for the one forecast above it to come true, frozen every day
     api.report_lines_grade    what came, against the row frozen before the report: read out of the company's own PDF within the hour
   One row per line: its last nine quarters and the coming one, what we expect, and a step in the staircase from last year's result to this one (or from what
   was expected to what came). ReportLines.html(rows, grade, name) → the block; ReportLines.wire(box) makes the two tabs work. Not another forecast: the lines
   add up to the number in the panel. */
(function () {
  'use strict';
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v), clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const num = (v, dp = 0) => !fin(v) ? '—' : (+(+v).toFixed(dp) < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sg = (v, dp = 0) => (+(+v).toFixed(dp) > 0 ? '+' : +(+v).toFixed(dp) < 0 ? '−' : '±') + num(Math.abs(+v), dp);
  const mill = (v, c) => { const a = Math.abs(+v); return a >= 1000 ? `${c} ${num(v / 1000, a >= 1e4 ? 1 : 2)} billion` : `${c} ${num(v)} million`; };
  const short = (v) => Math.abs(+v) >= 1e4 ? `${num(v / 1000, 1)} bn` : num(v);

  const CSS = `
  .rl { margin-top: 26px; padding-top: 20px; border-top: 1px solid var(--border); } .rl-h { display: flex; flex-wrap: wrap; gap: 8px 16px; align-items: baseline; justify-content: space-between; margin-bottom: 6px; } .rl-h h4 { font-family: var(--sans); font-size: 16px; font-weight: 600; color: var(--text1); margin: 0; }
  .rl-tabs { display: inline-flex; border: 1px solid var(--border); border-radius: 999px; padding: 2px; } .rl-tabs button { font: 500 12px var(--sans); color: var(--text2); background: none; border: 0; border-radius: 999px; padding: 6px 13px; cursor: pointer; } .rl-tabs button[aria-selected="true"] { background: rgba(79,195,247,.16); color: var(--text1); } .rl-tabs button:focus-visible { outline: 2px solid var(--ice); outline-offset: 1px; }
  .rl-p { font-family: var(--sans); font-size: 15.5px; line-height: 1.55; color: var(--text2); max-width: 92ch; margin: 0 0 14px; } .rl-p b { color: var(--text1); font-weight: 600; }
  .rl-g { display: grid; grid-template-columns: minmax(170px, 1.05fr) 212px 118px 82px minmax(200px, 1.25fr); column-gap: 20px; font-size: 13px; } .rl-r { display: grid; grid-column: 1 / -1; grid-template-columns: subgrid; align-items: center; border-top: 1px solid var(--border); min-height: 62px; } .rl-r.top { min-height: 0; border-top: 0; font-size: 11px; color: var(--text3); padding-bottom: 6px; } .rl-r.sum { min-height: 40px; color: var(--text1); font-weight: 600; } .rl-r.sum + .rl-r { border-top-color: rgba(255,255,255,.16); } .rl-r.end { border-top-color: rgba(255,255,255,.22); }
  .rl-n { color: var(--text1); line-height: 1.4; padding: 9px 0; } .rl-n small { display: block; color: var(--text3); font-size: 11.5px; line-height: 1.45; margin-top: 3px; font-weight: 400; } .rl-v { text-align: right; font-family: var(--mono); font-variant-numeric: tabular-nums; color: var(--text1); } .rl-v small { display: block; font-size: 11px; color: var(--text3); margin-top: 2px; font-weight: 400; white-space: nowrap; } .rl-v.dim { color: var(--text2); font-weight: 400; }
  .rl-r.top .rl-v { font-family: inherit; color: var(--text3); } .rl svg { display: block; width: 100%; overflow: visible; } .rl svg text { font-family: var(--mono); } .rl-m svg { height: 46px; } .rl-c { position: relative; align-self: stretch; } .rl-c i { position: absolute; top: 50%; height: 16px; margin-top: -8px; border-radius: 3px; min-width: 2px; } .rl-c i.g { background: linear-gradient(90deg, #1f7a52, #43e097); } .rl-c i.r { background: linear-gradient(270deg, #8c2f34, #f06060); } .rl-c i.t { width: 3px; min-width: 3px; margin-left: -1.5px; background: var(--text1); height: 22px; margin-top: -11px; box-shadow: 0 0 9px rgba(255,255,255,.45); }
  .rl-c u { position: absolute; top: -1px; bottom: 0; width: 0; border-left: 1px dashed rgba(255,255,255,.2); } .rl-c em { position: absolute; top: 50%; transform: translateY(-50%); font: 500 12px var(--mono); font-style: normal; white-space: nowrap; color: var(--text1); }
  .rl-x { font-size: 12.5px; line-height: 1.6; color: var(--text3); margin: 14px 0 0; max-width: 104ch; }
  @media (max-width: 1080px) { .rl-g { grid-template-columns: minmax(150px, 1fr) 168px 104px 74px minmax(150px, 1fr); column-gap: 14px; } }
  @media (max-width: 760px) { .rl-g { grid-template-columns: minmax(0, 1fr) auto; column-gap: 14px; } .rl-r.top, .rl-ly { display: none; } .rl-r { padding: 10px 0; row-gap: 6px; } .rl-n { grid-column: 1; padding: 0; } .rl-v { grid-column: 2; grid-row: 1; } .rl-m { grid-column: 1; } .rl-c { grid-column: 1 / -1; min-height: 26px; } .rl-r.sum .rl-m { display: none; } .rl-p { font-size: 14.5px; } .rl-m svg { max-width: 230px; } }`;
  let styled = false; const style = () => { if (styled) return; styled = true; const s = document.createElement('style'); s.textContent = CSS; document.head.appendChild(s); };

  /* nine quarters and the coming one, each line on its own scale; last year's same quarter is the lighter one */
  const qi = (s) => { const [q, y] = String(s).split(' '); return +y * 4 + +q[1]; };
  function mini(H, next, lab, ccy, came) {
    const end = qi(lab), all = H.filter((h) => end - qi(h[0]) <= 9 && end > qi(h[0])).concat([[lab, next]]), W = 212, Ht = 46, v = all.map((h) => +h[1]), hi = Math.max(0, ...v), lo = Math.min(0, ...v), span = hi - lo || 1, Y = (x) => 2 + (1 - (x - lo) / span) * (Ht - 4), cw = W / 10, w = cw - 5;
    return `<svg viewBox="0 0 ${W} ${Ht}" preserveAspectRatio="none" role="img" aria-label="Its last ${all.length - 1} quarters and the next">` + all.map((h) => { const back = end - qi(h[0]), x = cw * (9 - back) + 2.5, a = Y(Math.max(0, h[1])), b = Y(Math.min(0, h[1])), last = !back, ly = back === 4;
      return `<g><title>${esc(h[0])}: ${ccy} ${num(h[1])} million${last && !came ? ', expected' : ''}</title><rect x="${x - 2.5}" y="0" width="${cw}" height="${Ht}" fill="transparent"/><rect x="${x}" y="${a.toFixed(1)}" width="${w}" height="${Math.max(1.5, b - a).toFixed(1)}" rx="2" fill="${last ? (came ? '#e8edf6' : 'url(#rlNext)') : ly ? '#4d8fbd' : '#27506f'}"${last && !came ? ' stroke="#4fc3f7" stroke-width="1" vector-effect="non-scaling-stroke"' : ''}/></g>`; }).join('') + `<line x1="0" x2="${W}" y1="${Y(0)}" y2="${Y(0)}" stroke="rgba(255,255,255,.28)" vector-effect="non-scaling-stroke"/></svg>`;
  }

  /* the staircase: every row starts where the row above ended */
  function stairs(from, steps) {
    let run = +from; const P = [run]; steps.forEach((d) => { run += +d; P.push(run); }); const lo = Math.min(...P), hi = Math.max(...P), pad = (hi - lo || Math.abs(hi) * .1 || 1) * .24, a = lo - pad, b = hi + pad, X = (v) => ((v - a) / (b - a)) * 100;
    return { X, P, cell: (k) => { const p = P[k], q = P[k + 1], l = Math.min(X(p), X(q)), w = Math.abs(X(q) - X(p)), up = q >= p, right = (up ? X(q) : X(p)) < 72; return `<u style="left:${X(p).toFixed(2)}%"></u><i class="${up ? 'g' : 'r'}" style="left:${l.toFixed(2)}%;width:${w.toFixed(2)}%"></i><em style="${right ? `left:calc(${Math.max(X(p), X(q)).toFixed(2)}% + 8px)` : `right:calc(${(100 - l).toFixed(2)}% + 8px)`}">${sg(steps[k])}</em>`; },
      mark: (v) => `<i class="t" style="left:${X(v).toFixed(2)}%"></i><em style="${X(v) < 72 ? `left:calc(${X(v).toFixed(2)}% + 9px)` : `right:calc(${(100 - X(v)).toFixed(2)}% + 9px)`}">${num(v)}</em>` };
  }

  const margin = (v, r) => fin(v) && fin(r) && +r ? `${num(100 * v / r, 1)} %` : null;
  function rowsOf(L, base, val, S, ccy, lab, came) {
    return L.map((z, k) => { const m = margin(val(z), came ? z.rev : z.rev), sub = fin(z.rev) ? `of ${short(z.rev)}${m && +val(z) > 0 ? `, ${m}` : ''}` : fin(z.miss) && !came ? `± ${num(z.miss)}` : '';
      return `<div class="rl-r"><div class="rl-n">${esc(z.name)}${z.why && !came ? `<small>${esc(z.why)}</small>` : ''}</div><div class="rl-m">${mini((z.hist || []).slice(-9), val(z), lab, ccy, came)}</div><div class="rl-v">${num(val(z))}<small>${sub}</small></div><div class="rl-v dim rl-ly">${num(base(z))}${!came && fin(z.rev_ly) && margin(base(z), z.rev_ly) && +base(z) > 0 ? `<small>${margin(base(z), z.rev_ly)}</small>` : ''}</div><div class="rl-c">${S.cell(k)}</div></div>`; }).join('');
  }

  function next(r, name) {
    const L = (r.lines || []).filter((z) => fin(z.v)), c = r.ccy || 'NOK', lab = `${r.period} ${r.fiscal_year}`, was = `${r.period} ${r.fiscal_year - 1}`, ly = L.reduce((t, z) => t + (+z.ly || 0), 0), end = L.reduce((t, z) => t + +z.v, 0), S = stairs(ly, L.map((z) => z.v - (+z.ly || 0)));
    const big = L.slice().sort((a, b) => Math.abs(b.v - (+b.ly || 0)) - Math.abs(a.v - (+a.ly || 0)))[0], d = big.v - (+big.ly || 0), g = ly > 0 ? 100 * (end / ly - 1) : null, M = esc(r.measure);
    const lead = `For that to come true ${M} has to be <b>${mill(end, c)}</b>${fin(g) && Math.abs(g) < 150 ? Math.abs(g) < 1.5 ? ', about the same as a year ago' : `, ${num(Math.abs(g))} % ${g > 0 ? 'more' : 'less'} than a year ago` : `, against ${num(ly)} a year ago`}. The biggest change is <b>${esc(big.name)}</b>: ${num(big.v)} million against ${num(+big.ly || 0)}.`;
    return `<p class="rl-p">${lead}</p><div class="rl-g"><div class="rl-r top"><div>Millions of ${esc({ NOK: 'kroner', USD: 'dollars', EUR: 'euros' }[c] || c)}</div><div>Nine quarters, and the next</div><div class="rl-v">We expect</div><div class="rl-v">A year ago</div><div>From ${was} to ${lab}</div></div>
      <div class="rl-r sum"><div class="rl-n">${was}</div><div class="rl-m"></div><div class="rl-v"></div><div class="rl-v dim rl-ly">${num(ly)}</div><div class="rl-c">${S.mark(ly)}</div></div>${rowsOf(L, (z) => +z.ly || 0, (z) => +z.v, S, c, lab, false)}
      <div class="rl-r sum end"><div class="rl-n">${lab}, expected</div><div class="rl-m"></div><div class="rl-v">${num(end)}</div><div class="rl-v dim rl-ly"></div><div class="rl-c">${S.mark(end)}</div></div></div>
      <p class="rl-x">The total is the forecast above; how it splits is our own work. Each line goes on from the same quarter last year with most of its latest growth, and what the company has said about the quarter on top. On 338 results of past divisions that missed by 20 % in the typical case, against 25 % for “the same as last year”. When the report comes, its own tables are read within the hour and every line is graded.</p>`;
  }
  function came(r, name) {
    const L = (r.lines || []).filter((z) => fin(z.v) && fin(z.e)), c = r.ccy || 'NOK', lab = `${r.period} ${r.fiscal_year}`, e = L.reduce((t, z) => t + +z.e, 0), end = L.reduce((t, z) => t + +z.v, 0), S = stairs(e, L.map((z) => z.v - z.e)), big = L.slice().sort((a, b) => Math.abs(b.v - b.e) - Math.abs(a.v - a.e))[0], g = e > 0 ? 100 * (end / e - 1) : null;
    const lead = `${esc(name)} made <b>${mill(end, c)}</b> of ${esc(r.measure)}${fin(g) ? Math.abs(g) < 1.5 ? ', as expected' : `, ${num(Math.abs(g))} % ${g > 0 ? 'more' : 'less'} than expected` : ''}. Most of the difference was <b>${esc(big.name)}</b>: ${num(big.v)} million against the ${num(big.e)} we had it down for.`;
    return `<p class="rl-p">${lead}</p><div class="rl-g"><div class="rl-r top"><div>Millions of ${esc({ NOK: 'kroner', USD: 'dollars', EUR: 'euros' }[c] || c)}</div><div>The quarters before, and ${lab}</div><div class="rl-v">Came</div><div class="rl-v">Expected</div><div>From expected to what came</div></div>
      <div class="rl-r sum"><div class="rl-n">Expected</div><div class="rl-m"></div><div class="rl-v"></div><div class="rl-v dim rl-ly">${num(e)}</div><div class="rl-c">${S.mark(e)}</div></div>${rowsOf(L, (z) => +z.e, (z) => +z.v, S, c, lab, true)}
      <div class="rl-r sum end"><div class="rl-n">${lab}</div><div class="rl-m"></div><div class="rl-v">${num(end)}</div><div class="rl-v dim rl-ly"></div><div class="rl-c">${S.mark(end)}</div></div></div>
      <p class="rl-x">${r.frozen_asof ? `Expected is the row we froze on ${new Date(r.frozen_asof + 'T12:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC' })}, the last one before the report.` : `Worked out afterwards, from what was known the day before the report and the analysts’ number that day; from the next report on it is frozen in advance.`} What came is read out of the company’s own report.</p>`;
  }

  let n = 0;
  function html(rows, grade, name) {
    const r = rows && rows[0], g = grade && grade[0]; if (!r || !(r.lines || []).length) return ''; style();
    const fresh = g && g.reported_at && Date.now() - Date.parse(g.reported_at) < 12 * 864e5, id = 'rl' + (++n), first = fresh ? 'c' : 'n';
    const H = Object.fromEntries((r.lines || []).map((z) => [z.code, z.hist || []])), gl = g && Object.assign({}, g, { lines: (g.lines || []).map((z) => Object.assign({}, z, { hist: (H[z.code] || []).filter((h) => { const [q, y] = h[0].split(' '); return +y * 10 + +q[1] < g.fiscal_year * 10 + +g.period[1]; }) })) });
    return `<div class="rl" id="${id}"><svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs><linearGradient id="rlNext" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="#4fc3f7" stop-opacity=".85"/><stop offset="1" stop-color="#4fc3f7" stop-opacity=".25"/></linearGradient></defs></svg><div class="rl-h"><h4>Line by line</h4>${g ? `<div class="rl-tabs" role="tablist"><button role="tab" data-t="n" aria-selected="${first === 'n'}">Next: ${esc(r.period)} ${r.fiscal_year}</button><button role="tab" data-t="c" aria-selected="${first === 'c'}">Last: ${esc(g.period)} ${g.fiscal_year}</button></div>` : ''}</div>
      <div data-p="n"${first === 'n' ? '' : ' hidden'}>${next(r, name)}</div>${g ? `<div data-p="c"${first === 'c' ? '' : ' hidden'}>${came(gl, name)}</div>` : ''}</div>`;
  }
  const wire = (box) => box.querySelectorAll('.rl-tabs button').forEach((b) => b.addEventListener('click', () => { const w = b.closest('.rl'); w.querySelectorAll('.rl-tabs button').forEach((x) => x.setAttribute('aria-selected', x === b)); w.querySelectorAll('[data-p]').forEach((p) => { p.hidden = p.dataset.p !== b.dataset.t; }); }));

  /* when the order book is due: what each year already holds, over the same report a year earlier (Kongsberg's own note) */
  function book(b, name) {
    if (!b || !fin(b.now && b.now[1]) || !fin(b.before && b.before[1])) return ''; style();
    const N = b.now.map(Number), O = b.before.map(Number), sum = (a) => a.reduce((x, y) => x + (y || 0), 0), top = Math.max(sum(N), sum(O)), r = N[1] / O[1], fill = ['#2b5f86', 'url(#rlBook)', '#152636'], bn = (v) => num(v / 1000, 1), nx = b.heads[1], ago = String(+nx - 1);
    const bar = (v, y, lab, cur) => { let x = 0; return `<text x="0" y="${y - 9}" font-size="11.5" fill="var(--text3)">${lab}</text>` + v.map((q, k) => { const w = 1000 * q / top, cx = x + w / 2, s = `<g><title>${esc(cur ? b.heads[k] : k === 0 ? b.heads[0].replace(/\d{4}/, (y4) => y4 - 1) : k === 1 ? ago : `${nx} and later`)}: NOK ${bn(q)} billion</title><rect x="${x + 1}" y="${y}" width="${Math.max(2, w - 2)}" height="34" rx="4" fill="${fill[k]}" opacity="${cur ? 1 : .62}"/>${w > 46 ? `<text x="${cx}" y="${y + 22}" text-anchor="middle" font-size="${k === 1 ? 15 : 12.5}" font-weight="${k === 1 ? 700 : 500}" fill="${k === 1 ? '#fff' : 'var(--text2)'}">${bn(q)}</text>` : ''}${w > 46 ? `<text x="${cx}" y="${y + 50}" text-anchor="middle" font-size="11" fill="${k === 1 ? 'var(--text1)' : 'var(--text3)'}">${esc(cur ? b.heads[k] : k === 0 ? b.heads[0].replace(/\d{4}/, (y4) => y4 - 1) : k === 1 ? ago : `${nx} and later`)}</text>` : ''}</g>`; x += w; return s; }).join(''); };
    return `<div class="lg-o"><h4>When the order book is due</h4><p class="lg-p">${esc(name)} still has <b>NOK ${num(sum(N) / 1000, 0)} billion</b> to deliver, and <b>${bn(N[1])} billion</b> of it is due in ${esc(nx)}. A year ago ${bn(O[1])} billion was due in ${ago}${fin(b.year) ? `, and about ${bn(b.year)} billion will have come in by the end of the year` : ''}. So ${esc(nx)} starts out ${r >= 1.9 ? 'about twice as full' : `${num(Math.abs(100 * (r - 1)), 0)} % ${r >= 1 ? 'fuller' : 'emptier'}`}. Whether it can build that fast is another matter: the plan is the company’s own, and plans slip.</p>
      <svg viewBox="0 0 1000 172" role="img" aria-label="Order book by the year it is due, now and a year ago" style="max-width:1000px"><defs><linearGradient id="rlBook" x1="0" x2="1"><stop offset="0" stop-color="#2f9fd3"/><stop offset="1" stop-color="#4fc3f7"/></linearGradient></defs>${bar(N, 18, `At the end of ${esc(b.asof)}, billion kroner`, true)}${bar(O, 106, 'A year earlier', false)}</svg></div>`;
  }

  window.ReportLines = { html, wire, book };
})();
