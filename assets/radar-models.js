/* radar-models.js — the radar's Models section (2026-12-22): every company we model (ENEXT worldintel/models,
   api.model_latest, guided variant) at today's prices, against the analysts and against the price, before the reports.

     #mdlPlot   a scatter: across, next year's EPS in the model against consensus; up, the model's value (a bank's fair
                P/B from ROE, else the own P/E band, else the sector's forward P/E) against the share price; dot size =
                market value; colour = banks or the rest (the legend says which); click a dot for the model
     #mdlSum    in words: how many sit below the analysts, the widest gaps either way, and the nowcast's record so far
                (api.nowcast_grade) so nobody mistakes a gap for an edge
     #mdlTable  the same companies as rows, sortable: the next report, the next quarter and next year against consensus,
                value against price, the driver that moves each most

   Reads api.model_latest, stock_overview (market value, industry; one unfiltered read, a filtered one is slow),
   report_calendar and nowcast_grade. Backend runbook: ENEXT docs/nowcast.md → Models. */
(function () {
  'use strict';
  const { safeGet } = window.INTEL;
  const $ = (id) => document.getElementById(id);
  const esc = (s) => s == null ? '' : String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const fin = (v) => v != null && v !== '' && isFinite(+v);
  const num = (v, dp = 1) => !fin(v) ? '—' : (+v < 0 ? '−' : '') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const sgn = (v, dp = 0) => !fin(v) ? '—' : (+v > 0 ? '+' : +v < 0 ? '−' : '±') + Math.abs(+v).toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const pctOf = (a, b) => fin(a) && fin(b) && +b ? (a - b) / Math.abs(b) * 100 : null;
  const dLab = (s) => s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }) : '—';
  const todayIso = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Oslo' }).format(new Date());
  const short = (l) => String(l || '').replace(/\s*\([^)]*\)/g, '').split(',')[0].replace(/ \d+ days earlier.*$/, '').trim();
  const COL = { bank: '#4fc3f7', other: '#f5a623' };          // ice / amber: the site's two accents, apart under CVD
  const S = { rows: [], sort: 'fy', filt: 'all', grade: [] };
  const THIN = 2;                       // a consensus of two analysts or fewer: shown hollow, left out of the widest gaps
  // next year's EPS for a standard move in the driver that swings the model most: +0.25 pp for a rate, else +10 %
  function sensFY(m, d, fy) {
    // the level each quarter carries: today's, or the model's own path (tanker rates fade, salmon follows its season). As
    // levelIn in dossier-model.js: keep the two identical
    const slope = +((m.below || {}).eps_per_mnok) || 0, pp = d.unit === '%', tk = (m.meta || {}).template === 'tankers';
    const lev = (l, k) => { const p = (d.path || {})[l]; return fin(p) && (tk || k < 0.05) ? +p : +d.latest || 0; };
    let dE = 0;
    for (const p of ['Q1', 'Q2', 'Q3', 'Q4']) { const l = `${p} ${fy}`, k = (d.known || {})[l]; if (k == null) continue; dE += (pp ? 0.25 : 0.1 * lev(l, +k)) * (1 - +k) * (+d.sens || 0); }
    return { pp, eps: dE * slope };
  }

  function build(models, ov, cal, grade) {
    const o = new Map((ov || []).map((r) => [r.isin, r]));
    const nx = new Map(); for (const c of cal || []) if (!nx.has(c.isin)) nx.set(c.isin, c);
    return (models || []).map((m) => {
      const y = (m.years || []).slice(-1)[0] || {}, q = m.q1 || {}, v = m.value || {}, s = o.get(m.isin) || {};
      const vb = v.pb_fair && fin(v.pb_fair.mid) ? ['fair P/B from ROE', v.pb_fair] : v.cycle ? ['at average rates', v.cycle]
        : v.own ? ['own P/E band', v.own] : v.peers ? ["sector's forward P/E", v.peers] : null;
      const price = fin(v.price) ? +v.price : fin(s.price_nok) ? +s.price_nok : null;
      const top = Object.values(m.drivers || {}).sort((a, b) => (+b.swing || 0) - (+a.swing || 0))[0];
      const sv = top && y.fy ? sensFY(m, top, y.fy) : null;
      const bank = (m.meta || {}).template === 'bank';
      return {
        isin: m.isin, ticker: m.ticker, name: (m.meta || {}).name || s.name || m.ticker, bank, industry: s.industry || (bank ? 'Banks' : ''),
        mcap: +s.mcap_mnok || null, asof: m.asof_date, fy: y.fy, eps: +y.eps, cons: fin(y.consensus_eps) ? +y.consensus_eps : null,
        gap: pctOf(+y.eps, y.consensus_eps), q: q.period ? `${q.period} ${q.fy}` : null, qkind: q.kind, qeps: fin(q.eps) ? +q.eps : null,
        qcons: fin(q.consensus_eps) ? +q.consensus_eps : null, qgap: pctOf(q.eps, q.consensus_eps), vb, price,
        vgap: vb && price ? pctOf(vb[1].mid, price) : null, top: top ? short(top.label) : null, rep: nx.get(m.isin) || null,
        n: fin(y.consensus_n) ? +y.consensus_n : 0, sens: sv && +y.eps ? { pp: sv.pp, pct: sv.eps / Math.abs(+y.eps) * 100 } : null,
        metric: ((m.meta || {}).metric || '').replace(/\s*\(.*\)\s*$/, ''),
      };
    }).filter((r) => r.gap != null || r.vgap != null);
  }

  /* ── the scatter: next year against consensus × value against price ── */
  function plot(rows) {
    const box = $('mdlPlot'), W = Math.max(300, Math.round(box.clientWidth || 640)), narrow = W < 560;
    const H = narrow ? 300 : 380, L = 46, R = 14, T = 18, B = 40;
    const xs = rows.map((r) => r.gap).filter(fin), ys = rows.map((r) => r.vgap).filter(fin);
    const xm = Math.min(45, Math.max(10, ...xs.map(Math.abs)) * 1.12), ym = Math.min(70, Math.max(10, ...ys.map(Math.abs)) * 1.12);
    const X = (v) => L + ((Math.max(-xm, Math.min(xm, v)) + xm) / (2 * xm)) * (W - L - R);
    const Y = (v) => T + (1 - (Math.max(-ym, Math.min(ym, v)) + ym) / (2 * ym)) * (H - T - B);
    const mmax = Math.max(...rows.map((r) => r.mcap || 0), 1), rad = (r) => 4.5 + Math.sqrt((r.mcap || 0) / mmax) * (narrow ? 13 : 17);
    const step = (m) => m > 40 ? 20 : m > 20 ? 10 : 5;
    let s = `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Models: next year's EPS against consensus (across) and value against price (up)">`;
    for (let v = -Math.floor(xm / step(xm)) * step(xm); v <= xm; v += step(xm)) s += `<line x1="${X(v)}" x2="${X(v)}" y1="${T}" y2="${H - B}" stroke="var(--grid)"/><text x="${X(v)}" y="${H - B + 14}" text-anchor="middle" fill="var(--text4)" font-size="9.5">${sgn(v)}%</text>`;
    for (let v = -Math.floor(ym / step(ym)) * step(ym); v <= ym; v += step(ym)) s += `<line x1="${L}" x2="${W - R}" y1="${Y(v)}" y2="${Y(v)}" stroke="var(--grid)"/><text x="${L - 6}" y="${Y(v) + 3}" text-anchor="end" fill="var(--text4)" font-size="9.5">${sgn(v)}%</text>`;
    s += `<line x1="${X(0)}" x2="${X(0)}" y1="${T}" y2="${H - B}" stroke="var(--axis)" stroke-dasharray="3 3"/><line x1="${L}" x2="${W - R}" y1="${Y(0)}" y2="${Y(0)}" stroke="var(--axis)" stroke-dasharray="3 3"/>`;
    const q = (x, y, a, t) => `<text x="${x}" y="${y}" text-anchor="${a}" fill="var(--text4)" font-size="9" letter-spacing=".06em">${t}</text>`;
    s += q(W - R - 4, T + 11, 'end', 'MODEL ABOVE THE ANALYSTS · PRICE BELOW OUR VALUE') + q(L + 4, H - B - 6, 'start', 'MODEL BELOW · PRICE ABOVE OUR VALUE');
    s += `<text x="${(L + W - R) / 2}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="10">next year's EPS: model against consensus →</text>`;
    s += `<text transform="translate(12 ${(T + H - B) / 2}) rotate(-90)" text-anchor="middle" fill="var(--text3)" font-size="10">our value against the price →</text>`;
    const pts = rows.filter((r) => fin(r.gap) && fin(r.vgap)).sort((a, b) => (b.mcap || 0) - (a.mcap || 0));
    // dots biggest first (small ones stay on top), each with a 2px ring of the surface so overlaps stay readable
    for (const r of pts) {
      const c = r.bank ? COL.bank : COL.other, thin = r.n <= THIN;     // thin coverage: a ring, not a disc
      s += `<circle class="mdl-dot" data-i="${r.isin}" cx="${X(r.gap).toFixed(1)}" cy="${Y(r.vgap).toFixed(1)}" r="${rad(r).toFixed(1)}" tabindex="0"` +
        (thin ? ` fill="var(--bg1)" fill-opacity=".9" stroke="${c}" stroke-width="2"/>` : ` fill="${c}" fill-opacity=".72" stroke="var(--bg1)" stroke-width="2"/>`);
    }
    // labels where they fit, biggest companies first, clear of the quadrant captions
    const cw = (t) => t.length * 6.1;
    const placed = [[W - R - 4 - cw('MODEL ABOVE THE ANALYSTS · PRICE BELOW OUR VALUE'), T + 1, W - R - 4, T + 14],
      [L + 4, H - B - 16, L + 4 + cw('MODEL BELOW · PRICE ABOVE OUR VALUE'), H - B - 3]];
    for (const r of pts) {
      const cx = X(r.gap), cy = Y(r.vgap), w = r.ticker.length * 6.2 + 4, h = 11, rr = rad(r);
      const cand = [[cx + rr + 3, cy + 3.5, 'start'], [cx - rr - 3, cy + 3.5, 'end'], [cx, cy - rr - 4, 'middle'], [cx, cy + rr + 11, 'middle']];
      for (const [lx, ly, a] of cand) {
        const x0 = a === 'start' ? lx : a === 'end' ? lx - w : lx - w / 2, box2 = [x0, ly - h + 2, x0 + w, ly + 2];
        if (box2[0] < L || box2[2] > W - R || box2[1] < T || box2[3] > H - B) continue;
        if (placed.some((p) => !(box2[2] < p[0] || box2[0] > p[2] || box2[3] < p[1] || box2[1] > p[3]))) continue;
        if (pts.some((o) => o !== r && Math.hypot(Math.max(box2[0] - X(o.gap), 0, X(o.gap) - box2[2]), Math.max(box2[1] - Y(o.vgap), 0, Y(o.vgap) - box2[3])) < rad(o) - 1)) continue;
        placed.push(box2); s += `<text x="${lx.toFixed(1)}" y="${ly.toFixed(1)}" text-anchor="${a}" fill="var(--text2)" font-size="10" pointer-events="none">${esc(r.ticker)}</text>`; break;
      }
    }
    box.innerHTML = s + '</svg><div class="mdl-tip" id="mdlTip" role="tooltip"></div>';
    const tip = $('mdlTip'), by = new Map(pts.map((r) => [r.isin, r]));
    box.querySelectorAll('.mdl-dot').forEach((c) => {
      const r = by.get(c.dataset.i);
      const show = () => {
        tip.innerHTML = tipHtml(r); tip.style.opacity = 1;
        const b = box.getBoundingClientRect(), d = c.getBoundingClientRect(), tw = tip.offsetWidth;
        let x = d.right - b.left + 8; if (x + tw > b.width) x = d.left - b.left - tw - 8;
        tip.style.left = Math.max(0, x) + 'px'; tip.style.top = Math.max(0, d.top - b.top - 10) + 'px';
      };
      c.addEventListener('mouseenter', show); c.addEventListener('focus', show);
      c.addEventListener('mouseleave', () => { tip.style.opacity = 0; });
      c.addEventListener('click', () => { location.href = `dossier.html?isin=${encodeURIComponent(r.isin)}#secModel`; });
    });
  }
  function tipHtml(r) {
    return `<b>${esc(r.ticker)}</b> ${esc(r.name)}<br>FY${r.fy} EPS <b>${num(r.eps, 2)}</b> vs ${num(r.cons, 2)} (${sgn(r.gap, 0)}%)` +
      `<br><span style="color:var(--text4)">consensus of ${r.n || 'no'} analyst${r.n === 1 ? '' : 's'}${r.n && r.n <= THIN ? ': thin' : ''}</span>` +
      (r.q ? `<br>${esc(r.q)}: ${num(r.qeps, 2)}${r.qcons != null ? ` vs ${num(r.qcons, 2)} (${sgn(r.qgap, 0)}%)` : ''}` : '') +
      (r.vb ? `<br>${esc(r.vb[0])}: ${num(r.vb[1].low, 0)}–${num(r.vb[1].high, 0)} vs ${num(r.price, 2)}` : '') +
      (r.top ? `<br>moved most by ${esc(r.top)}` : '') + (r.rep ? `<br>reports ${dLab(r.rep.planned_date)}${r.rep.source === 'estimated' ? ' (est.)' : ''}` : '') +
      '<br><span style="color:var(--text4)">click for the model</span>';
  }

  /* ── in words, with the record beside it ── */
  function summary(rows) {
    const g = rows.filter((r) => fin(r.gap)), below = g.filter((r) => r.gap < -2), above = g.filter((r) => r.gap > 2);
    const wide = g.filter((r) => r.n > THIN), thin = g.length - wide.length;
    const lo = wide.slice().sort((a, b) => a.gap - b.gap).filter((r) => r.gap < -2).slice(0, 3), hi = wide.slice().sort((a, b) => b.gap - a.gap).filter((r) => r.gap > 2).slice(0, 2);
    const fy = (g[0] || {}).fy;
    const nm = (r) => `<a href="dossier.html?isin=${encodeURIComponent(r.isin)}#secModel">${esc(r.ticker)}</a> ${sgn(r.gap, 0)}%${r.top ? ` <small>(${esc(r.top)})</small>` : ''}`;
    const gr = S.grade, n = gr.length, won = gr.filter((x) => +x.nowcast_abs_err < +x.consensus_abs_err).length, inr = gr.filter((x) => x.in_range).length;
    return `<div class="mdl-sum-l">For ${fy}, the models sit <b>below the analysts at ${below.length}</b> of ${g.length} companies and above at ${above.length}.
      ${lo.length ? `Widest below, where at least ${THIN + 1} analysts publish: ${lo.map(nm).join(', ')}.` : ''}${hi.length ? ` Above: ${hi.map(nm).join(', ')}.` : ''}
      ${thin ? `<small>${thin} of the ${g.length} have a consensus of ${THIN} analysts or fewer (hollow dots), where a wide gap says as much about the one estimate as about the model.</small>` : ''}</div>
      <div class="mdl-sum-r">${n ? `<b>Before you trust a gap:</b> the nowcast behind each model's next quarter has been graded on ${n} report${n > 1 ? 's' : ''} so far,
        closer than consensus in ${won} and inside its own range in ${inr}. No edge proven yet; the models' own record starts with the February reports.`
        : 'No report has graded a model yet; the record starts with the February reports.'}</div>`;
  }

  /* ── the table ── */
  const SORTS = { fy: (a, b) => (a.gap ?? 1e9) - (b.gap ?? 1e9), q: (a, b) => (a.qgap ?? 1e9) - (b.qgap ?? 1e9),
    value: (a, b) => (b.vgap ?? -1e9) - (a.vgap ?? -1e9), date: (a, b) => String((a.rep || {}).planned_date || '9').localeCompare(String((b.rep || {}).planned_date || '9')) };
  function bar(v, span) {
    if (!fin(v)) return '<span class="mdl-bar"></span>';
    const w = Math.min(50, Math.abs(v) / span * 50);
    return `<span class="mdl-bar">${v >= 0 ? `<i style="left:50%;width:${w.toFixed(1)}%;background:var(--up)"></i>` : `<i style="right:50%;width:${w.toFixed(1)}%;background:var(--dn)"></i>`}</span>`;
  }
  function table(rows) {
    const rs = rows.slice().sort(SORTS[S.sort]), fy = (rows[0] || {}).fy;
    const th = (k, t, cls = '') => `<th class="${cls}">${k ? `<button data-s="${k}" class="${S.sort === k ? 'on' : ''}" aria-pressed="${S.sort === k}">${t}</button>` : t}</th>`;
    return `<div class="mdl-tw"><table class="mdl-tbl"><thead><tr>${th('', 'Company')}${th('date', 'Report')}${th('q', 'Next quarter vs consensus', 'num')}${th('fy', `FY${fy} vs consensus`, 'num')}${th('value', 'Our value vs price', 'num')}${th('', 'Moved most by')}</tr></thead><tbody>${
      rs.map((r) => `<tr><td class="co"><a href="dossier.html?isin=${encodeURIComponent(r.isin)}#secModel"><b>${esc(r.ticker)}</b></a><small>${esc(r.name)} · ${esc(r.industry)}</small></td>` +
        `<td>${r.rep ? `${dLab(r.rep.planned_date)}<small>${r.rep.source === 'estimated' ? 'estimated' : 'filed'}</small>` : '—'}</td>` +
        `<td class="num">${r.qeps != null ? `${num(r.qeps, 2)} <span class="vs">vs ${r.qcons != null ? num(r.qcons, 2) : '—'}</span>` : '—'}${bar(r.qgap, 40)}<small>${r.q ? esc(r.q) + (r.qkind === 'nowcast' ? ' · nowcast' : ' · model') : ''}${r.qgap != null ? ` · ${sgn(r.qgap, 0)}%` : ''}</small></td>` +
        `<td class="num">${num(r.eps, 2)} <span class="vs">vs ${num(r.cons, 2)}</span>${bar(r.gap, 40)}<small>${r.gap != null ? `${sgn(r.gap, 0)}% · ` : ''}${r.n ? `${r.n} analyst${r.n === 1 ? '' : 's'}${r.n <= THIN ? ', thin' : ''}` : 'no consensus'}</small></td>` +
        `<td class="num">${r.vb ? `${num(r.vb[1].low, 0)}–${num(r.vb[1].high, 0)} <span class="vs">vs ${num(r.price, 2)}</span>` : '—'}${bar(r.vgap, 60)}<small>${r.vb ? `${esc(r.vb[0])} · ${sgn(r.vgap, 0)}% to the middle` : ''}</small></td>` +
        `<td class="drv">${esc(r.top || '—')}${r.sens && fin(r.sens.pct) ? `<small>${r.sens.pp ? '+0.25 pp' : '+10 %'} → FY${r.fy} EPS ${sgn(r.sens.pct, 1)}%</small>` : ''}</td></tr>`).join('')}</tbody></table></div>`;
  }

  function paint() {
    const rows = S.rows.filter((r) => S.filt === 'all' || (S.filt === 'banks' ? r.bank : !r.bank));
    $('mdlSum').innerHTML = summary(rows);
    plot(rows);
    $('mdlTable').innerHTML = table(rows);
  }

  async function render() {
    const [models, ov, cal, grade] = await Promise.all([
      safeGet('model_latest?variant=eq.guided&select=isin,ticker,asof_date,years,ntm,value,meta,drivers,q1:quarters->0,below'),
      safeGet('stock_overview?select=isin,name,industry,mcap_mnok,price_nok'),
      safeGet(`report_calendar?kind=eq.results&reported_at=is.null&planned_date=gte.${todayIso}&select=isin,fiscal_year,period,planned_date,source&order=planned_date.asc`),
      safeGet('nowcast_grade?variant=eq.guided&select=ticker,fiscal_year,period,nowcast_eps,consensus_eps,actual_eps,nowcast_abs_err,consensus_abs_err,in_range'),
    ]);
    S.rows = build(models, ov, cal, grade); S.grade = grade || [];
    if (!S.rows.length) { $('mdlSum').innerHTML = '<div class="empty" style="padding:14px">No models yet.</div>'; return; }
    const asof = S.rows.map((r) => r.asof).sort().slice(-1)[0];
    $('mdlAsof').textContent = `${S.rows.length} models · run ${dLab(asof)}`;
    $('mdlLegend').innerHTML = `<span><i style="background:${COL.bank}"></i>Banks (${S.rows.filter((r) => r.bank).length})</span><span><i style="background:${COL.other}"></i>Commodities (${S.rows.filter((r) => !r.bank).length})</span><span><i style="background:none;border:2px solid var(--text3);width:7px;height:7px"></i>${THIN} analysts or fewer</span><span>Size: market value</span><span>Click a dot or a name for its model</span>`;
    document.getElementById('models').addEventListener('click', (e) => {
      const f = e.target.closest('[data-mf]'), s = e.target.closest('[data-s]');
      if (f) { S.filt = f.dataset.mf; document.querySelectorAll('[data-mf]').forEach((b) => { b.classList.toggle('on', b === f); b.setAttribute('aria-pressed', b === f); }); paint(); }
      else if (s) { S.sort = s.dataset.s; $('mdlTable').innerHTML = table(S.rows.filter((r) => S.filt === 'all' || (S.filt === 'banks' ? r.bank : !r.bank))); }
    });
    let w = window.innerWidth, t;
    window.addEventListener('resize', () => { if (window.innerWidth === w) return; w = window.innerWidth; clearTimeout(t); t = setTimeout(() => plot(S.rows.filter((r) => S.filt === 'all' || (S.filt === 'banks' ? r.bank : !r.bank))), 150); });
    paint();
  }
  window.RadarModels = { render };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', () => render().catch((e) => console.error('radar-models', e)));
  else render().catch((e) => console.error('radar-models', e));
})();
