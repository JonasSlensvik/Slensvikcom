/* ═══════════════════════════════════════════════════════════════════════════
   WORLD.JS — slensvik.com global intelligence board (world.html)
   ─────────────────────────────────────────────────────────────────────────────
   Reads the ENEXT world-intel tables through PostgREST (api.slensvik.com):
     world_board               registry ⨝ snapshot — every series, one request
     world_brief               ranked intel cards (rules engine, per day)
     world_regime              daily risk-regime score + components
     world_country_snapshot    one JSON doc per country (globe, drawer, table)
     world_hotspots / world_chokepoint_snapshot / world_hazards
     world_tension_global / world_sanctions_* / world_power / world_reservoir*
     world_source_health       pipeline observability
     rpc/world_history         compact multi-series history (arrays)
   Depends on d3 v7 + topojson-client (jsDelivr) and assets/intel.js.
   Everything renders from data; every text that came from an API is escaped.
   ═══════════════════════════════════════════════════════════════════════ */
(function () {
  'use strict';

  const API = (window.INTEL && window.INTEL.API) || 'https://api.slensvik.com';
  const QS = new URLSearchParams(location.search);
  const REDUCE = !!(window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches) || QS.has('static');
  const COARSE = !!(window.matchMedia && matchMedia('(pointer: coarse)').matches);
  const YEAR = new Date().getUTCFullYear();
  const MINUS = '−';
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  const isNum = (v) => v != null && isFinite(v);

  /* ── formatting (en-US grouping; true minus signs) ─────────────────────── */
  const NF = {};
  const nf = (dp) => (NF[dp] = NF[dp] || new Intl.NumberFormat('en-US', { minimumFractionDigits: dp, maximumFractionDigits: dp }));
  const fmt = (v, dp = 2) => (isNum(v) ? nf(dp).format(v).replace('-', MINUS) : '—');
  const sgn = (v, dp = 2, suf = '') => {
    if (!isNum(v)) return '—';
    const r = +(+v).toFixed(dp);          // sign of what is shown, so −0.004 never renders as "−0.00"
    return (r > 0 ? '+' : r < 0 ? MINUS : '±') + nf(dp).format(Math.abs(r)) + suf;
  };
  const cls = (v) => (!isNum(v) || v === 0 ? 'flat' : v > 0 ? 'up' : 'dn');
  const fixMinus = (s) => String(s).replace(/(^|[\s(:~])-(?=[\d$€.])/g, '$1' + MINUS);
  const pDate = (s) => (s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z') : null);
  const iso = (d) => d.toISOString().slice(0, 10);
  const addDays = (d, n) => new Date(d.getTime() + n * 864e5);
  const dShort = (d) => (d ? d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }) : '—');
  const dLong = (d) => (d ? d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' }) : '—');
  function ago(ts) {
    if (!ts) return '—';
    const s = (Date.now() - new Date(ts).getTime()) / 1000;
    if (s < 90) return 'just now';
    if (s < 3600) return Math.round(s / 60) + ' min ago';
    if (s < 86400 * 1.5) return Math.round(s / 3600) + ' h ago';
    return Math.round(s / 86400) + ' d ago';
  }

  // level of a series in its natural unit
  function lvl(r, v) {
    v = v === undefined ? r.last : v;
    if (!isNum(v)) return '—';
    const u = r.unit || '', dp = r.decimals != null ? r.decimals : 2;
    if (u === '%') return fmt(v, Math.min(2, dp)) + '%';
    if (u.indexOf('USD/') === 0) return '$' + fmt(v, dp);
    if (u === 'EUR/MWh') return '€' + fmt(v, dp);
    if (u === 'USc/bu' || u === 'USc/lb') return fmt(v, dp) + '¢';
    if (u === 'NOK/kWh') return fmt(v, 3);
    if (u === 'NOK/kg') return fmt(v, 2);
    if (u === 'USD bn') return '$' + fmt(v, 0) + 'bn';
    if (u === 'k') return fmt(v, 0) + 'k';
    if (u === 'pp') return sgn(v * 100, 0, 'bp');
    if (r.asset_class === 'crypto') return '$' + fmt(v, dp);
    return fmt(v, dp);
  }
  // a move in the series' own change mode
  function chg(r, v) {
    if (!isNum(v)) return '—';
    if (r.chg_mode === 'bp') return sgn(v, 0, 'bp');
    if (r.chg_mode === 'pct') return sgn(v, Math.abs(v) >= 10 ? 1 : 2, '%');
    if (r.unit === '%') return sgn(v, Math.min(2, r.decimals != null ? r.decimals : 1), 'pp');
    return sgn(v, r.decimals != null ? Math.min(3, r.decimals) : 2);
  }

  /* ── data layer ────────────────────────────────────────────────────────── */
  async function api(path, timeout = 25000) {
    const ctl = new AbortController();
    const t = setTimeout(() => ctl.abort(), timeout);
    try {
      const r = await fetch(`${API}/${path}`, { headers: { Accept: 'application/json' }, signal: ctl.signal });
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return await r.json();
    } finally { clearTimeout(t); }
  }
  const HCACHE = new Map();      // sid → {days, dates:[Date], vals:[number]}
  async function history(ids, days = 400) {
    const need = ids.filter((id) => !(HCACHE.has(id) && HCACHE.get(id).days >= days));
    if (need.length) {
      const since = iso(addDays(new Date(), -days));
      const rows = await api(`rpc/world_history?ids=${encodeURIComponent('{' + need.join(',') + '}')}&since=${since}`);
      for (const id of need) HCACHE.set(id, { days, dates: [], vals: [] });
      for (const r of rows || []) HCACHE.set(r.series_id, { days, dates: r.dates.map(pDate), vals: r.vals });
    }
    const out = {};
    const cut = addDays(new Date(), -days);
    for (const id of ids) {
      const h = HCACHE.get(id);
      if (!h) continue;
      const pts = [];
      for (let i = 0; i < h.dates.length; i++) if (h.dates[i] >= cut) pts.push([h.dates[i], h.vals[i]]);
      out[id] = pts;
    }
    return out;
  }

  const S = {
    board: new Map(), boardList: [], docs: new Map(), brief: [], regime: [], regimeNow: null,
    hot: [], choke: [], hazards: [], health: [], lastRun: null, geoGlobal: [], assets: [], assetHaz: [], ships: [], planes: [], farms: [], quakes: [], wells: [],
  };
  const B = (id) => S.board.get(id);

  /* ═══ CHART KIT (SVG, d3 scales/shapes) ═══════════════════════════════════ */
  const RO = ('ResizeObserver' in window) ? new ResizeObserver((entries) => {
    for (const e of entries) {
      const el = e.target;
      clearTimeout(el._rz);
      el._rz = setTimeout(() => { if (el._draw && el.clientWidth !== el._w) el._draw(); }, 120);
    }
  }) : null;
  function mount(el, drawFn) {
    el._draw = () => { el._w = el.clientWidth; drawFn(el); };
    if (RO && !el._ro) { RO.observe(el); el._ro = true; }
    el._draw();
  }
  function tipAt(el, html, x, y) {
    let tt = el.querySelector(':scope > .tt');
    if (!tt) { tt = document.createElement('div'); tt.className = 'tt'; el.appendChild(tt); }
    tt.innerHTML = html;
    tt.style.display = 'block';
    const w = tt.offsetWidth, h = tt.offsetHeight, W = el.clientWidth;
    let left = x + 14; if (left + w > W) left = x - w - 14; if (left < 0) left = 0;
    tt.style.left = left + 'px';
    tt.style.top = clamp(y - h / 2, -10, (el.clientHeight || 200) - h + 10) + 'px';
  }
  function tipHide(el) { const tt = el.querySelector(':scope > .tt'); if (tt) tt.style.display = 'none'; }
  const trow = (color, val, label) =>
    `<div class="tr"><i style="background:${color}"></i><b>${val}</b><span>${esc(label)}</span></div>`;

  function timeTickFmt(domain) {
    const span = (domain[1] - domain[0]) / 864e5;
    if (span > 500) return (d) => d.toLocaleDateString('en-GB', { month: 'short', year: '2-digit', timeZone: 'UTC' });
    if (span > 120) return (d) => d.toLocaleDateString('en-GB', { month: 'short', timeZone: 'UTC' });
    return (d) => d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  }

  /* lineChart(el, {series:[{key,label,color,data:[[x,y]],width,area,muted}], yFmt, xType:'time'|'num',
       xTicks:[[v,label]], bands:[{y0,y1,color}], hLines:[{y,color,label}], endLabels, yDomain, tipFmt,
       dots:[{x,y,color,hollow}], tipExtra: (x) => html}) */
  function lineChart(el, cfg) { mount(el, (e) => drawLineChart(e, cfg)); }
  function drawLineChart(el, cfg) {
    const W = el.clientWidth, H = el.clientHeight || 200;
    if (W < 60) return;
    const series = (cfg.series || []).filter((s) => s.data && s.data.filter((p) => isNum(p[1])).length > 1);
    if (!series.length) { el.innerHTML = '<div class="empty">No data yet</div>'; return; }
    const m = Object.assign({ t: 10, r: cfg.endLabels ? 70 : 12, b: 22, l: 46 }, cfg.margin || {});
    const num = cfg.xType === 'num';
    const xs = num ? (cfg.xScale === 'linear' ? d3.scaleLinear() : d3.scalePow().exponent(0.5)) : d3.scaleUtc();
    const allX = series.flatMap((s) => s.data.map((p) => p[0]));
    xs.domain(cfg.xDomain || d3.extent(allX)).range([m.l, W - m.r]);
    let ext = d3.extent(series.flatMap((s) => s.data.map((p) => p[1]).filter(isNum))
      .concat((cfg.hLines || []).map((h) => h.y).filter(isNum)));
    if (cfg.yDomain) ext = cfg.yDomain;
    const pad = (ext[1] - ext[0]) * 0.08 || Math.abs(ext[0]) * 0.05 || 1;
    const lo = ext[0] >= 0 ? Math.max(0, ext[0] - pad) : ext[0] - pad;
    const ys = d3.scaleLinear().domain(cfg.yDomain ? ext : [lo, ext[1] + pad]).nice(4).range([H - m.b, m.t]);
    const yf = cfg.yFmt || ((v) => fmt(v, 2));
    let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="${esc(cfg.aria || 'chart')}">`;
    for (const b of cfg.bands || []) {
      const y0 = ys(clamp(b.y1, ys.domain()[0], ys.domain()[1])), y1 = ys(clamp(b.y0, ys.domain()[0], ys.domain()[1]));
      if (y1 > y0) s += `<rect x="${m.l}" y="${y0}" width="${W - m.l - m.r}" height="${y1 - y0}" fill="${b.color}"/>`;
    }
    for (const t of ys.ticks(4)) {
      s += `<line x1="${m.l}" x2="${W - m.r}" y1="${ys(t)}" y2="${ys(t)}" stroke="var(--grid)"/>`;
      s += `<text x="${m.l - 7}" y="${ys(t) + 3}" text-anchor="end" fill="var(--text3)" font-size="9.5">${esc(yf(t))}</text>`;
    }
    if (num) {
      for (const [v, lab] of cfg.xTicks || []) {
        s += `<text x="${xs(v)}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="9.5">${esc(lab)}</text>`;
      }
    } else {
      const tf = timeTickFmt(xs.domain());
      for (const t of xs.ticks(Math.max(2, Math.floor(W / 95)))) {
        s += `<text x="${xs(t)}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="9.5">${esc(tf(t))}</text>`;
      }
    }
    for (const h of cfg.hLines || []) {
      s += `<line x1="${m.l}" x2="${W - m.r}" y1="${ys(h.y)}" y2="${ys(h.y)}" stroke="${h.color || 'var(--axis)'}" stroke-width="1"/>`;
      if (h.label) s += `<text x="${W - m.r - 4}" y="${ys(h.y) - 4}" text-anchor="end" fill="var(--text4)" font-size="9">${esc(h.label)}</text>`;
    }
    const line = d3.line().defined((p) => isNum(p[1])).x((p) => xs(p[0])).y((p) => ys(p[1]))
      .curve(cfg.step ? d3.curveStepAfter : (num ? d3.curveMonotoneX : d3.curveLinear));
    const ord = series.slice().sort((a, b) => (a.muted ? 0 : 1) - (b.muted ? 0 : 1));
    for (const se of ord) {
      if (se.area) {
        const area = d3.area().defined((p) => isNum(p[1])).x((p) => xs(p[0])).y0(ys(Math.max(ys.domain()[0], Math.min(0, ys.domain()[1])))).y1((p) => ys(p[1]));
        s += `<path d="${area(se.data)}" fill="${se.color}" opacity="0.1"/>`;
      }
      s += `<path d="${line(se.data)}" fill="none" stroke="${se.color}" stroke-width="${se.width || (se.muted ? 1.2 : 2)}" stroke-linejoin="round" stroke-linecap="round" opacity="${se.muted ? 0.9 : 1}"/>`;
    }
    // end dots + labels (dropped if they would collide — legend + tooltip carry identity then)
    const ends = series.filter((se) => !se.muted).map((se) => {
      const pts = se.data.filter((p) => isNum(p[1]));
      const p = pts[pts.length - 1];
      return { se, x: xs(p[0]), y: ys(p[1]), v: p[1] };
    }).sort((a, b) => a.y - b.y);
    let labelsOk = cfg.endLabels;
    for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 13) labelsOk = false;
    for (const e of ends) {
      s += `<circle cx="${e.x}" cy="${e.y}" r="4" fill="${e.se.color}" stroke="#0b0f17" stroke-width="2"/>`;
      if (labelsOk) s += `<text x="${e.x + 8}" y="${e.y + 3.5}" fill="var(--text2)" font-size="10">${esc(e.se.label)} <tspan fill="var(--text1)">${esc(yf(e.v))}</tspan></text>`;
    }
    for (const d of cfg.dots || []) s += `<circle cx="${xs(d.x)}" cy="${ys(d.y)}" r="4" fill="${d.hollow ? '#0b0f17' : d.color}" stroke="${d.hollow ? d.color : '#0b0f17'}" stroke-width="${d.hollow ? 1.8 : 2}"/>`;
    s += `<line class="xh" x1="0" x2="0" y1="${m.t}" y2="${H - m.b}" stroke="var(--text3)" stroke-width="1" style="display:none"/>`;
    s += `<rect class="hit" x="${m.l}" y="0" width="${W - m.l - m.r}" height="${H}" fill="transparent"/></svg>`;
    el.innerHTML = s;
    const svg = el.querySelector('svg'), xh = svg.querySelector('.xh');
    const move = (ev) => {
      const r = svg.getBoundingClientRect();
      const px = (ev.clientX - r.left) * (W / r.width);
      const xv = xs.invert(px);
      let rows = '', snapX = null;
      const list = series.slice().sort((a, b) => (a.muted ? 1 : 0) - (b.muted ? 1 : 0));
      let head = '';
      for (const se of list) {
        const pts = se.data;
        let i = d3.bisector((p) => p[0]).center(pts, xv);
        if (i < 0 || i >= pts.length || !isNum(pts[i][1])) continue;
        const p = pts[i];
        if (snapX == null) { snapX = xs(p[0]); head = num ? (cfg.xLabel ? cfg.xLabel(p[0]) : fmt(p[0], 2)) : dLong(p[0]); }
        rows += trow(se.color, esc(cfg.tipFmt ? cfg.tipFmt(se, p[1]) : yf(p[1])), se.label);
      }
      if (snapX == null) return;
      if (cfg.tipExtra) rows += cfg.tipExtra(xs.invert(snapX)) || '';
      xh.setAttribute('x1', snapX); xh.setAttribute('x2', snapX); xh.style.display = '';
      tipAt(el, `<div class="td">${esc(head)}</div>${rows}`, snapX * (r.width / W), (ev.clientY - r.top));
    };
    svg.addEventListener('pointermove', move);
    svg.addEventListener('pointerleave', () => { xh.style.display = 'none'; tipHide(el); });
  }

  /* hbars(el, {items:[{label,value,sub,color,hl}], fmt, diverging}) — horizontal bars, labels left */
  function hbars(el, cfg) { mount(el, (e) => drawHbars(e, cfg)); }
  function drawHbars(el, cfg) {
    const items = (cfg.items || []).filter((it) => isNum(it.value));
    const W = el.clientWidth;
    if (!items.length) { el.innerHTML = '<div class="empty">No data yet</div>'; return; }
    const rowH = cfg.rowH || 20, H = items.length * rowH + 6;
    el.style.height = H + 'px';
    const lab = cfg.labelW || 92, vw = 62;
    const max = d3.max(items, (d) => Math.abs(d.value)) || 1;
    const x = cfg.diverging ? d3.scaleLinear().domain([-max, max]).range([lab + vw, W - vw])
      : d3.scaleLinear().domain([0, max]).range([lab, W - vw]);
    const f = cfg.fmt || ((v) => fmt(v, 2));
    const x0 = x(0);
    let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}">`;
    if (cfg.diverging) s += `<line x1="${x0}" x2="${x0}" y1="0" y2="${H}" stroke="var(--axis)"/>`;
    items.forEach((it, i) => {
      const y = i * rowH + 3, bh = Math.min(12, rowH - 7), cy = y + rowH / 2 - 1;
      const xv = x(it.value), bx = Math.min(x0, xv), bw = Math.max(1.5, Math.abs(xv - x0));
      const col = it.color || (cfg.diverging ? (it.value >= 0 ? 'var(--up)' : 'var(--dn)') : 'var(--s1)');
      s += `<g class="hb" data-i="${i}">`;
      s += `<rect x="0" y="${y - 2}" width="${W}" height="${rowH}" fill="transparent"/>`;
      s += `<text x="${cfg.diverging ? lab + vw - 8 - (it.value < 0 ? Math.abs(xv - x0) + 4 : 0) : lab - 8}" y="${cy + 3.5}" text-anchor="end" fill="${it.hl ? 'var(--amber)' : 'var(--text2)'}" font-size="10.5">${esc(it.label)}</text>`;
      s += `<rect x="${bx}" y="${cy - bh / 2}" width="${bw}" height="${bh}" rx="2" fill="${col}" opacity="${it.hl ? 1 : 0.82}"/>`;
      const tx = it.value >= 0 || !cfg.diverging ? xv + 6 : xv - 6;
      s += `<text x="${tx}" y="${cy + 3.5}" text-anchor="${it.value >= 0 || !cfg.diverging ? 'start' : 'end'}" fill="var(--text1)" font-size="10" class="num">${esc(f(it.value))}</text>`;
      s += `</g>`;
    });
    // re-place labels of negative bars so they sit left of the bar's end
    s += `</svg>`;
    el.innerHTML = s;
    if (cfg.diverging) {
      // labels: always in the left gutter
      $$('g.hb text:first-of-type', el).forEach((t) => { t.setAttribute('x', lab - 8 + vw - vw); });
    }
    el.querySelectorAll('g.hb').forEach((g) => {
      const it = items[+g.dataset.i];
      g.addEventListener('pointermove', (ev) => {
        const r = el.getBoundingClientRect();
        tipAt(el, `<div class="td">${esc(it.label)}</div>${trow(it.value >= 0 ? 'var(--up)' : 'var(--dn)', esc(f(it.value)), it.sub || '')}`,
          ev.clientX - r.left, ev.clientY - r.top);
      });
      g.addEventListener('pointerleave', () => tipHide(el));
    });
  }

  /* columns(el, {items:[{x:Date,value,label}], fmt, color}) — vertical bars on a time axis */
  function columns(el, cfg) { mount(el, (e) => drawColumns(e, cfg)); }
  function drawColumns(el, cfg) {
    const items = (cfg.items || []).filter((it) => isNum(it.value));
    const W = el.clientWidth, H = el.clientHeight || 200;
    if (!items.length || W < 60) { el.innerHTML = '<div class="empty">No data yet</div>'; return; }
    const m = { t: 8, r: 8, b: 22, l: 40 };
    const x = d3.scaleBand().domain(items.map((d, i) => i)).range([m.l, W - m.r]).paddingInner(0.18);
    const y = d3.scaleLinear().domain([0, d3.max(items, (d) => d.value) || 1]).nice(4).range([H - m.b, m.t]);
    const bw = Math.min(24, x.bandwidth());
    const f = cfg.fmt || ((v) => fmt(v, 0));
    let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}">`;
    for (const t of y.ticks(4)) {
      s += `<line x1="${m.l}" x2="${W - m.r}" y1="${y(t)}" y2="${y(t)}" stroke="var(--grid)"/>`;
      s += `<text x="${m.l - 6}" y="${y(t) + 3}" text-anchor="end" fill="var(--text3)" font-size="9.5">${esc(f(t))}</text>`;
    }
    const every = Math.ceil(items.length / Math.max(2, Math.floor(W / 80)));
    items.forEach((it, i) => {
      const bx = x(i) + (x.bandwidth() - bw) / 2, by = y(it.value), bh = Math.max(0.5, y(0) - by);
      const r = Math.min(2, bw / 2, bh);
      s += `<path class="cb" data-i="${i}" d="M${bx},${y(0)}V${by + r}Q${bx},${by} ${bx + r},${by}H${bx + bw - r}Q${bx + bw},${by} ${bx + bw},${by + r}V${y(0)}Z" fill="${it.color || cfg.color || 'var(--s1)'}"/>`;
      if (i % every === 0 && it.x) {
        const lab = it.x instanceof Date ? it.x.toLocaleDateString('en-GB', { month: 'short', year: '2-digit', timeZone: 'UTC' }) : it.x;
        s += `<text x="${x(i) + x.bandwidth() / 2}" y="${H - 6}" text-anchor="middle" fill="var(--text3)" font-size="9.5">${esc(lab)}</text>`;
      }
    });
    s += `<rect class="hit" x="${m.l}" y="0" width="${W - m.l - m.r}" height="${H}" fill="transparent"/></svg>`;
    el.innerHTML = s;
    const svg = el.querySelector('svg');
    svg.addEventListener('pointermove', (ev) => {
      const r = svg.getBoundingClientRect();
      const px = (ev.clientX - r.left) * (W / r.width);
      const i = clamp(Math.floor((px - m.l) / x.step()), 0, items.length - 1);
      const it = items[i];
      svg.querySelectorAll('.cb').forEach((p) => p.setAttribute('opacity', +p.dataset.i === i ? 1 : 0.55));
      tipAt(el, `<div class="td">${esc(it.label || (it.x instanceof Date ? dLong(it.x) : it.x))}</div>${trow(it.color || cfg.color || 'var(--s1)', esc(f(it.value)), cfg.unit || '')}`,
        ev.clientX - r.left, ev.clientY - r.top);
    });
    svg.addEventListener('pointerleave', () => { svg.querySelectorAll('.cb').forEach((p) => p.setAttribute('opacity', 1)); tipHide(el); });
  }

  /* spark(values) → inline SVG string; end dot coloured by direction over the window */
  function spark(vals, o = {}) {
    const w = o.w || 120, h = o.h || 26;
    const v = (vals || []).map((x) => (isNum(x) ? +x : null));
    const pts = v.map((y, i) => [i, y]).filter((p) => p[1] != null);
    if (pts.length < 2) return `<svg width="${w}" height="${h}"></svg>`;
    let lo = d3.min(pts, (p) => p[1]), hi = d3.max(pts, (p) => p[1]);
    if (o.ref) { lo = Math.min(lo, d3.min(o.ref.filter(isNum))); hi = Math.max(hi, d3.max(o.ref.filter(isNum))); }
    if (hi === lo) { hi += 1; lo -= 1; }
    const X = (i) => 2 + (i / (v.length - 1)) * (w - 6), Y = (y) => h - 3 - ((y - lo) / (hi - lo)) * (h - 6);
    const line = d3.line().defined((p) => p[1] != null).x((p) => X(p[0])).y((p) => Y(p[1]));
    const col = o.color || 'var(--s1)';
    const first = pts[0][1], last = pts[pts.length - 1];
    const dir = o.dirColor === false ? col : (last[1] > first ? 'var(--up)' : last[1] < first ? 'var(--dn)' : 'var(--text3)');
    // fluid: stretch to the container's width (tiles) — non-scaling strokes keep the line crisp;
    // the end dot is dropped there because a non-uniform stretch would turn it into an ellipse
    let s = o.fluid
      ? `<svg viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" style="width:100%;height:${h}px;display:block" aria-hidden="true">`
      : `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" aria-hidden="true">`;
    if (o.ref) {
      const rp = o.ref.map((y, i) => [i, isNum(y) ? y : null]);
      s += `<path d="${line(rp)}" fill="none" stroke="var(--s-muted)" stroke-width="1.2"${o.fluid ? ' vector-effect="non-scaling-stroke"' : ''}/>`;
    }
    if (o.fill !== false) {
      const area = d3.area().defined((p) => p[1] != null).x((p) => X(p[0])).y0(h - 2).y1((p) => Y(p[1]));
      s += `<path d="${area(v.map((y, i) => [i, y]))}" fill="${col}" opacity="0.09"/>`;
    }
    s += `<path d="${line(v.map((y, i) => [i, y]))}" fill="none" stroke="${col}" stroke-width="1.4" stroke-linejoin="round"${o.fluid ? ' vector-effect="non-scaling-stroke"' : ''}/>`;
    if (!o.fluid) s += `<circle cx="${X(last[0])}" cy="${Y(last[1])}" r="2.6" fill="${dir}" stroke="#0b0f17" stroke-width="1.5"/>`;
    return s + '</svg>';
  }

  /* ═══ GLOBE (canvas 2D + d3-geo orthographic) ═══════════════════════════════ */
  const LANES = [   // stylised main sea lanes (waypoints hug the water); `via` = chokepoints that colour them
    { via: ['chokepoint1', 'chokepoint4'], pts: [[121.5, 31], [119.8, 24.7], [113, 14], [104.2, 1.3], [95, 6], [80.5, 5.5], [62, 13], [50, 12.6], [43.35, 12.6], [38.5, 20], [33.5, 27.5], [32.5, 29.9], [32.3, 31.3], [25, 34], [12, 37.3], [-5.6, 35.95], [-10, 41], [-9, 44], [-5, 48.5], [1.5, 51], [4, 52]] },
    { via: ['chokepoint7'], pts: [[104.2, 1.3], [90, -6], [60, -26], [20.5, -35.5], [5, -25], [-12, 5], [-18, 26], [-11, 37], [-9.5, 43], [-5, 48.5], [1.5, 51]] },
    { via: ['chokepoint6'], pts: [[50, 27], [56.4, 26.4], [58.5, 24], [63, 20], [73, 11], [80.5, 5.5]] },
    { via: ['chokepoint6'], pts: [[56.4, 26.4], [58.5, 24], [60, 16], [62, 13]] },
    { via: [], pts: [[121.5, 31], [130, 33], [142, 35.5], [165, 40], [-170, 42], [-150, 40], [-130, 36], [-118.3, 33.7]] },
    { via: ['chokepoint2'], pts: [[-118.3, 33.7], [-110, 20], [-92, 12], [-79.9, 9.1], [-79.5, 9.4], [-76, 13], [-73.7, 20], [-70, 26], [-74, 40.5]] },
    { via: ['chokepoint22'], pts: [[-79.5, 9.4], [-83, 15], [-85.6, 21.8], [-89, 26], [-94.8, 29.3]] },
    { via: [], pts: [[-74, 40.5], [-60, 42], [-40, 46], [-20, 49], [-5, 49.5], [1.5, 51]] },
    { via: ['chokepoint3'], pts: [[30.7, 46.5], [29.6, 43.5], [29.1, 41.2], [26.4, 40.2], [25, 37.5], [25, 34]] },
    { via: ['chokepoint10'], pts: [[24, 59.5], [19, 57], [14, 55.3], [12.85, 55.5], [11, 57.5], [8, 57.2], [4, 55], [1.5, 51]] },
    { via: ['chokepoint11', 'chokepoint12'], pts: [[113, 14], [119.8, 24.7], [122.5, 30], [129.2, 34.1], [135, 35]] },
    { via: ['chokepoint15'], pts: [[104.2, 1.3], [110, -5], [115.8, -8.4], [118, -15], [112, -25], [115.5, -32]] },
  ];
  const HOT_RGB = '240,96,96';

  function sunPos(date) {        // sub-solar point (NOAA low-precision formulae; ~0.01°)
    const d = date.getTime() / 864e5 + 2440587.5 - 2451545.0;
    const rad = Math.PI / 180;
    const g = (357.529 + 0.98560028 * d) * rad;
    const q = 280.459 + 0.98564736 * d;
    const L = (q + 1.915 * Math.sin(g) + 0.020 * Math.sin(2 * g)) * rad;
    const e = (23.439 - 0.00000036 * d) * rad;
    const ra = Math.atan2(Math.cos(e) * Math.sin(L), Math.cos(L)) / rad;
    const dec = Math.asin(Math.sin(e) * Math.sin(L)) / rad;
    const gmst = (18.697374558 + 24.06570982441908 * d) % 24;
    let lon = ra - gmst * 15;
    lon = ((lon + 540) % 360) - 180;
    return [lon, dec];
  }

  function starLayer(W, H, density, bright) {
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const c = document.createElement('canvas');
    c.width = Math.max(2, Math.round(W * dpr)); c.height = Math.max(2, Math.round(H * dpr));
    const g = c.getContext('2d');
    for (let i = 0; i < Math.round(W * H / density); i++) {
      g.fillStyle = `rgba(190,208,255,${(bright ? 0.4 + Math.random() * 0.45 : 0.12 + Math.random() * 0.2).toFixed(2)})`;
      g.beginPath();
      g.arc(Math.random() * c.width, Math.random() * c.height, (0.35 + Math.random() * (bright ? 0.95 : 0.5)) * dpr, 0, Math.PI * 2);
      g.fill();
    }
    return c;
  }

  function makeGlobe(canvas, hooks) {
    const ctx = canvas.getContext('2d');
    const proj = d3.geoOrthographic().clipAngle(90).precision(0.6);
    const path = d3.geoPath(proj, ctx);
    const grat = d3.geoGraticule10();
    let W = 0, H = 0, R = 0, zoom = 1, zoomTo = 1;
    let rot = [-14, -30], rotTo = null;
    // Deep zoom (2026-12-20, Jonas: "the zoom only zooms a little bit"): up to ×80, a fjord or a harbour. The land gets
    // finer as you zoom (world-atlas 110m → 50m → 10m, fetched on demand), only what is in view is drawn, and the land
    // is cached between frames, so idle animation costs only the markers.
    const ZMAX = 80, LAT = 85;
    const LOD = { '110m': null, '50m': null, '10m': null };
    let landCv = null, landKey = '', fillVer = 0, places = [];
    const slowMs = {};
    let spinning = !REDUCE, lastTouch = 0, vx = 0, vy = 0;
    let feats = [], mesh = null, fill = () => null;
    let hoverKey = null, stars = null, starsFar = null;
    let raf = 0, lastDraw = 0, inView = true, cost = 14, turn = 0;      // cost: ms a picture takes, averaged; turn: how far the idle spin has got up to speed
    let laneAt = 0, drawnAt = 0;           // how far the beads have come along the lanes, in degrees
    let chokes = [], hazards = [], beacons = [], hots = [], assets = [], ships = [], planes = [], farms = [], quakes = [], wells = [], fleet = [], fleetOn = null, sky = null;
    const over = { night: true, lanes: true, choke: true, hazards: true, beacons: true, hot: true, assets: true, farms: true, ships: true, fleet: true, planes: true, quakes: true, wells: true };
    const t0 = performance.now();

    function place() {
      const wide = W > 900, phone = W < 600;
      // phones: the globe sits between the stacked copy (top) and the legend + layer row (bottom)
      R = Math.min(wide ? W * 0.33 : phone ? W * 0.42 : W * 0.44, H * (phone ? 0.29 : 0.43)) * zoom;
      proj.scale(R).translate([wide ? W * 0.55 : W / 2, phone ? H * 0.47 : H / 2 + (wide ? 0 : 18)]).rotate([rot[0], rot[1], 0]);
      const pr = zoom >= 3 ? 0 : 0.6;        // zoomed in, a segment between two vertices is straight enough on screen
      if (proj.precision() !== pr) proj.precision(pr);
      const ce = zoom >= 3 ? [[-30, -30], [W + 30, H + 30]] : null;     // …and what falls off the canvas is cut early
      const ce0 = proj.clipExtent();
      if (!ce !== !ce0 || (ce && (ce0[1][0] !== ce[1][0] || ce0[1][1] !== ce[1][1]))) proj.clipExtent(ce);
    }
    function resize() {
      const r = canvas.getBoundingClientRect();
      W = r.width; H = r.height;
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      canvas.width = Math.round(W * dpr); canvas.height = Math.round(H * dpr);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      stars = starsFar = null;
      place(); draw(performance.now());
    }
    const visible = (lonlat) => d3.geoDistance(lonlat, [-rot[0], -rot[1]]) < Math.PI / 2 - 0.03;

    function draw(now) {
      if (W < 50) return;
      const s = (now - t0) / 1000, gone = drawnAt ? clamp((now - drawnAt) / 1000, 0, 0.1) : 0;
      drawnAt = Math.max(drawnAt, now);
      place();
      const [cx, cy] = proj.translate();
      ctx.clearRect(0, 0, W, H);
      if (!stars) { stars = starLayer(W, H, 5200, true); starsFar = starLayer(W, H, 1500, false); }
      ctx.globalAlpha = REDUCE ? 0.7 : 0.55 + 0.2 * Math.sin(s * 0.3); ctx.drawImage(starsFar, 0, 0, W, H);
      ctx.globalAlpha = REDUCE ? 0.9 : 0.75 + 0.25 * Math.sin(1.3 + s * 0.2); ctx.drawImage(stars, 0, 0, W, H);
      ctx.globalAlpha = 1;
      // atmosphere
      let g = ctx.createRadialGradient(cx, cy, R * 0.94, cx, cy, R * 1.28);
      g.addColorStop(0, 'rgba(79,195,247,0.20)'); g.addColorStop(0.35, 'rgba(79,195,247,0.07)'); g.addColorStop(1, 'rgba(79,195,247,0)');
      ctx.fillStyle = g; ctx.beginPath(); ctx.arc(cx, cy, R * 1.28, 0, Math.PI * 2); ctx.fill();
      // ocean
      g = ctx.createRadialGradient(cx - R * 0.35, cy - R * 0.4, R * 0.05, cx, cy, R);
      g.addColorStop(0, '#12233a'); g.addColorStop(0.55, '#0a1526'); g.addColorStop(1, '#050a14');
      ctx.fillStyle = g; ctx.beginPath(); path({ type: 'Sphere' }); ctx.fill();
      // graticule, countries and borders: from the cache when the view hasn't changed
      const win = viewWin(cx, cy);
      const want = lodFor(zoom, win), use = moving(now) && (slowMs[want] || 0) > 22 ? coarser(want) : want;
      drawnLOD = use;
      const key = `${use}|${rot[0].toFixed(4)}|${rot[1].toFixed(4)}|${zoom.toFixed(5)}|${W}x${H}|${fillVer}`;
      if (key !== landKey) {
        const t1 = performance.now();
        renderLand(use, win);
        slowMs[use] = performance.now() - t1; landKey = key;
      }
      ctx.drawImage(landCv, 0, 0, W, H);
      if (zoom > 1.6 && hooks.needLOD) hooks.needLOD('50m');
      if (zoom > 4.5 && hooks.needLOD) hooks.needLOD('10m');
      if (zoom > 2 && hooks.needPlaces) hooks.needPlaces();
      const kmpp = 6371 / R;                                                    // km per pixel at the centre
      const zf = Math.min(2, 1 + Math.log2(Math.max(1, zoom)) * 0.18);         // markers grow a little with the zoom
      const boxes = hooks.uiBoxes ? uiBoxes(now) : [];                          // label boxes this frame (the page's
      const onScreen = (x, y) => x > -24 && x < W + 24 && y > -24 && y < H + 24;  // buttons and copy first)
      const label = (txt, x, y, font, color, dx = 7, dy = 3) => {
        ctx.font = font;
        const w = ctx.measureText(txt).width, bx = [x + dx - 5, y + dy - 11, x + dx + w + 5, y + dy + 5];
        if (boxes.some((p) => bx[0] < p[2] && bx[2] > p[0] && bx[1] < p[3] && bx[3] > p[1])) return false;
        boxes.push(bx); ctx.textAlign = 'left';
        ctx.lineWidth = 3; ctx.strokeStyle = 'rgba(5,10,20,0.75)'; ctx.strokeText(txt, x + dx, y + dy);
        ctx.fillStyle = color; ctx.fillText(txt, x + dx, y + dy);
        return true;
      };
      // night side
      if (over.night) {
        const [slon, slat] = sunPos(new Date());
        const anti = [slon + 180, -slat];
        for (const [rad, a] of [[96, 0.07], [92, 0.09], [88, 0.1], [82, 0.1], [74, 0.08]]) {
          ctx.beginPath(); path(d3.geoCircle().center(anti).radius(rad)());
          ctx.fillStyle = `rgba(2,5,14,${a})`; ctx.fill();
        }
      }
      // the weather and the heat (assets/sky.js): over the land, under everything that has a name
      if (sky) sky.draw(ctx, { lon: -rot[0], lat: -rot[1], R, cx, cy, W, H, zoom }, now);
      // lanes: beads that travel at 16 px a second. A bead's place is kept in degrees along its lane, so turning or zooming the
      // globe takes it along with the sea and never pushes it; zooming in, new beads fade in between the old ones
      if (over.lanes && zoom < 16) {
        const deg = R * D2R, lev = Math.floor(Math.log2(deg / 7)), more = Math.log2(deg / 7) - lev, gap = 0.625 / Math.pow(2, lev);
        if (!REDUCE) laneAt += gone * 16 / deg;
        frameMatrix();
        const M = FM, see = zoom > 6 ? clamp(1 - Math.log2(zoom / 6) / Math.log2(16 / 6), 0, 1) : 1, ink = {};
        for (const ln of LANES) {
          const st = worstStatus(ln.via), B = ln.vec || (ln.vec = beadLine(ln.pts)), two = ink[st] || (ink[st] = [[], []]);
          let x0 = 0, y0 = 0, on0 = false;
          for (let i = 0, k = 0; k < B.length; i++, k += 3) {
            const x = M[3] + M[0] * B[k] + M[1] * B[k + 1] + M[2] * B[k + 2], y = M[7] + M[4] * B[k] + M[5] * B[k + 1] + M[6] * B[k + 2];
            const on = M[8] * B[k] + M[9] * B[k + 1] + M[10] * B[k + 2] > 0.02 && x > -40 && x < W + 40 && y > -40 && y < H + 40;
            if (i && on && on0) {
              const len = Math.hypot(x - x0, y - y0) || 1, ux = 0.8 * (x - x0) / len, uy = 0.8 * (y - y0) / len, from = (i - 1) * LANE_STEP;
              for (let j = Math.ceil((from - laneAt) / gap), d; (d = j * gap + laneAt - from) < LANE_STEP; j++) {
                const f = d / LANE_STEP, px = x0 + (x - x0) * f, py = y0 + (y - y0) * f;
                two[j & 1].push(px - ux, py - uy, px + ux, py + uy);
              }
            }
            x0 = x; y0 = y; on0 = on;
          }
        }
        ctx.save(); ctx.lineCap = 'round'; ctx.lineWidth = 1.3;
        for (const st in ink) {
          ctx.strokeStyle = st === 'disrupted' ? 'rgba(240,96,96,0.62)' : st === 'surging' ? 'rgba(245,166,35,0.6)' : 'rgba(126,210,250,0.5)';
          ink[st].forEach((L, odd) => {
            ctx.globalAlpha = see * (odd ? more : 1);
            ctx.beginPath();
            for (let i = 0; i < L.length; i += 4) { ctx.moveTo(L[i], L[i + 1]); ctx.lineTo(L[i + 2], L[i + 3]); }
            ctx.stroke();
          });
        }
        ctx.restore();
      }
      // hotspot pulses
      if (over.hot) {
        for (const h of hots) {
          if (!h.c || !visible(h.c)) continue;
          const [x, y] = proj(h.c);
          const ph = REDUCE ? 0.4 : ((s * 0.45 + h.ph) % 1);
          const rr = 5 + ph * (10 + 8 * Math.min(2, (h.spike || 1) - 1));
          ctx.beginPath(); ctx.arc(x, y, rr, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(${HOT_RGB},${(0.75 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1.4; ctx.stroke();
          ctx.beginPath(); ctx.arc(x, y, 2.2, 0, Math.PI * 2); ctx.fillStyle = `rgba(${HOT_RGB},0.95)`; ctx.fill();
        }
      }
      // chokepoints
      if (over.choke) {
        for (const c of chokes) {
          if (!visible([c.lon, c.lat])) { c.px = null; continue; }
          const [x, y] = proj([c.lon, c.lat]); c.px = [x, y];
          const col = c.status === 'disrupted' ? '240,96,96' : c.status === 'surging' ? '245,166,35' : '126,210,250';
          const big = (c.ref_vessels || 0) > 15000;
          if (c.status === 'disrupted' || c.status === 'surging') {
            const ph = REDUCE ? 0.5 : (s * 0.6 + c.ph) % 1;
            ctx.beginPath(); ctx.arc(x, y, 4 + ph * 12, 0, Math.PI * 2);
            ctx.strokeStyle = `rgba(${col},${(0.7 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1.2; ctx.stroke();
          }
          const k = big ? 4.2 : 3.2;
          ctx.beginPath(); ctx.moveTo(x, y - k); ctx.lineTo(x + k * 0.9, y + k * 0.7); ctx.lineTo(x - k * 0.9, y + k * 0.7); ctx.closePath();
          ctx.fillStyle = `rgba(${col},0.95)`; ctx.fill();
          ctx.strokeStyle = '#050a14'; ctx.lineWidth = 1; ctx.stroke();
          if (zoom > 1.35 && big) label(c.name, x, y, '500 9px IBM Plex Mono, monospace', 'rgba(200,215,235,0.85)', 7, 3);
        }
      }
      // hazards
      if (over.hazards) {
        for (const h of hazards) {
          if (!isNum(h.lat) || !visible([h.lon, h.lat])) { h.px = null; continue; }
          const [x, y] = proj([h.lon, h.lat]); h.px = [x, y];
          const col = h.alert_level === 'Red' ? '240,96,96' : '245,166,35';
          const ph = REDUCE ? 0.3 : (s * 0.35 + h.ph) % 1;
          ctx.beginPath(); ctx.arc(x, y, 3.5 + ph * 9, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(${col},${(0.55 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1; ctx.stroke();
          ctx.beginPath(); ctx.arc(x, y, 3.2, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(${col},0.95)`; ctx.lineWidth = 1.6; ctx.stroke();
        }
      }
      // earthquakes, a week of them (USGS): a ring as wide as it was strong, fading as it ages; the last day's still ripple
      if (over.quakes) {
        for (const q of quakes) {
          if (!visible([q.lon, q.lat])) { q.px = null; continue; }
          const [x, y] = proj([q.lon, q.lat]); if (!onScreen(x, y)) { q.px = null; continue; } q.px = [x, y];
          const r = (2 + Math.pow(Math.max(0, q.mag - 4.4), 1.5) * 3.1) * zf, a = Math.max(0.25, 1 - q.days / 8);
          if (q.days < 1 && !REDUCE) { const ph = (s * 0.4 + q.ph) % 1; ctx.beginPath(); ctx.arc(x, y, r + ph * (6 + r), 0, Math.PI * 2); ctx.strokeStyle = `rgba(196,150,255,${(0.6 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1; ctx.stroke(); }
          ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fillStyle = `rgba(178,124,255,${(0.16 * a).toFixed(3)})`; ctx.fill(); ctx.strokeStyle = `rgba(205,166,255,${(0.95 * a).toFixed(3)})`; ctx.lineWidth = 1.3; ctx.stroke();
          if (q.mag >= 6 && zoom > 1.3) label('M' + q.mag.toFixed(1), x, y, '600 9px IBM Plex Mono, monospace', 'rgba(222,200,255,0.95)', r + 4, 3);
        }
      }
      // wells being drilled on the Norwegian shelf (Sodir), by the name the rig broadcasts
      if (over.wells && zoom > 1.6) {
        for (const w of wells) {
          if (!visible([w.lon, w.lat])) { w.px = null; continue; }
          const [x, y] = proj([w.lon, w.lat]); if (!onScreen(x, y)) { w.px = null; continue; } w.px = [x, y];
          const k = 5 * zf; ctx.beginPath(); ctx.moveTo(x - k * .62, y + k * .7); ctx.lineTo(x, y - k); ctx.lineTo(x + k * .62, y + k * .7); ctx.moveTo(x - k * .36, y); ctx.lineTo(x + k * .36, y); ctx.strokeStyle = '#ffd27a'; ctx.lineWidth = 1.7; ctx.stroke();
          label(w.prospect || w.well, x, y, '600 10px IBM Plex Mono, monospace', '#ffe3ab', 8, -3);
        }
      }
      // salmon farms (Fiskeridirektoratet's register): a small salmon-pink dot per sea site, named when zoomed far in
      if (over.farms) {
        const r = (zoom > 2.4 ? 2.6 : zoom > 1.6 ? 1.9 : 1.3) * Math.min(zf, 1.6);
        for (const f of farms) {
          if (!visible([f.lon, f.lat])) { f.px = null; continue; }
          const [x, y] = proj([f.lon, f.lat]);
          if (!onScreen(x, y)) { f.px = null; continue; }
          f.px = [x, y];
          ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fillStyle = 'rgba(250,128,114,0.85)'; ctx.fill();
          if (kmpp < 0.2 && f.name) label(f.name, x, y, '500 9px IBM Plex Mono, monospace', 'rgba(250,160,148,0.9)', 5, 3);
        }
      }
      // company assets (company watch): a small square per asset in its company's colour, a red ring when a disaster is near
      if (over.assets) {
        const placed = [];                    // label boxes drawn so far: a label that would overlap one is skipped
        for (const a of assets) {
          if (!visible([a.lon, a.lat])) { a.px = null; continue; }
          const [x, y] = proj([a.lon, a.lat]); a.px = [x, y];
          if (a.alert) {
            const ph = REDUCE ? 0.4 : (s * 0.5 + a.ph) % 1;
            ctx.beginPath(); ctx.arc(x, y, 4 + ph * 11, 0, Math.PI * 2);
            ctx.strokeStyle = `rgba(240,96,96,${(0.8 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1.3; ctx.stroke();
          }
          const k = (zoom > 1.6 ? 4.2 : 3.6) * Math.min(zf, 1.5);
          const gl = ctx.createRadialGradient(x, y, 0, x, y, k * 3);
          gl.addColorStop(0, a.color + '66'); gl.addColorStop(1, a.color + '00');
          ctx.fillStyle = gl; ctx.beginPath(); ctx.arc(x, y, k * 3, 0, Math.PI * 2); ctx.fill();
          ctx.save(); ctx.translate(x, y); ctx.rotate(Math.PI / 4);
          ctx.fillStyle = a.color; ctx.fillRect(-k, -k, 2 * k, 2 * k);
          ctx.strokeStyle = 'rgba(232,238,247,0.9)'; ctx.lineWidth = 1; ctx.strokeRect(-k, -k, 2 * k, 2 * k); ctx.restore();
          const lab = zoom > 1.9 ? a.short : a.ticker;       // zoomed out: the company's ticker, once per cluster
          ctx.font = (zoom > 1.9 ? '500' : '600') + ' 9px IBM Plex Mono, monospace';
          const w = ctx.measureText(lab).width, bx = [x + 7, y - 6, x + 9 + w, y + 6];
          if (!placed.some((p) => bx[0] < p[2] + 6 && bx[2] > p[0] - 6 && bx[1] < p[3] + 2 && bx[3] > p[1] - 2) &&
              !boxes.some((p) => bx[0] < p[2] && bx[2] > p[0] && bx[1] < p[3] && bx[3] > p[1])) {
            placed.push(bx); boxes.push(bx); ctx.fillStyle = zoom > 1.9 ? 'rgba(210,222,240,0.9)' : a.color; ctx.textAlign = 'left'; ctx.fillText(lab, x + 7, y + 3);
          }
        }
      }
      // the shipping companies' own ships at their last port anywhere (Global Fishing Watch, up to four days old): ships in the same port bunch round it like seeds, so a busy port is a
      // large bunch. Filled: it lies there; a ring: it has left, and nobody knows where it is now. The way it came is drawn for the ship under the pointer only
      if (over.fleet && zoom < 40) {
        const k = Math.min(zf, 1.5), r = 1.7 * k;
        if (fleetOn && fleetOn.way && fleetOn.way.length > 1) {
          const W4 = fleetOn.way.map((w) => [w[0], w[1]]), at = Math.min(1, REDUCE ? 1 : (now - fleetOn.t0) / 700);
          ctx.save(); ctx.lineCap = 'round'; ctx.strokeStyle = fleetOn.ink; ctx.lineWidth = 1.5; ctx.globalAlpha = 0.85; ctx.setLineDash([2, 5]); ctx.beginPath();
          const upto = at * (W4.length - 1); for (let i = 0; i < upto; i++) { const f = Math.min(1, upto - i); path({ type: 'LineString', coordinates: [W4[i], f < 1 ? d3.geoInterpolate(W4[i], W4[i + 1])(f) : W4[i + 1]] }); } ctx.stroke(); ctx.setLineDash([]);
          for (const w of fleetOn.way.slice(0, -1)) { if (!visible(w)) continue; const [x, y] = proj(w); ctx.beginPath(); ctx.arc(x, y, 2.4 * k, 0, Math.PI * 2); ctx.fillStyle = '#050a14'; ctx.fill(); ctx.stroke(); if (w[3]) label(w[3], x, y, '500 9px IBM Plex Mono, monospace', 'rgba(210,222,240,0.92)', 7, 5); }
          ctx.restore();
        }
        for (const f of fleet) {
          if (!visible(f.c)) { f.px = null; continue; }
          const q = proj(f.c), d = f.n ? 2.35 * k * Math.sqrt(f.n) : 0, x = q[0] + d * Math.cos(f.n * 2.39996), y = q[1] + d * Math.sin(f.n * 2.39996);
          if (!onScreen(x, y)) { f.px = null; continue; }
          f.px = [x, y]; ctx.beginPath(); ctx.arc(x, y, f === fleetOn ? r + 1.4 : r, 0, Math.PI * 2);
          if (f.here || f === fleetOn) { ctx.fillStyle = f.ink; ctx.fill(); } else { ctx.strokeStyle = f.ink; ctx.lineWidth = 1; ctx.stroke(); }
        }
      }
      // ships in Norwegian waters (Kystverket AIS): a dot, cargo ice-blue, tanker amber; zoomed in, a hull along the
      // course (a ring when moored) and, deeper still, the ship's name
      if (over.ships) {
        const r = (zoom > 1.9 ? 2.4 : zoom > 1.3 ? 1.9 : 1.5) * Math.min(zf, 1.5);
        for (const sh of ships) {
          if (!visible([sh.lon, sh.lat])) { sh.px = null; continue; }
          const [x, y] = proj([sh.lon, sh.lat]);
          if (!onScreen(x, y)) { sh.px = null; continue; }
          sh.px = [x, y];
          const col = sh.ship_class === 'tanker' ? 'rgba(245,166,35,0.95)' : 'rgba(126,210,250,0.9)';
          if (kmpp < 2.5 && isNum(sh.cog) && (sh.sog || 0) >= 0.5) {
            const k = 3.4 * zf;
            ctx.save(); ctx.translate(x, y); ctx.rotate((sh.cog * Math.PI) / 180);
            ctx.beginPath(); ctx.moveTo(0, -k); ctx.lineTo(k * 0.42, k * 0.15); ctx.lineTo(k * 0.32, k * 0.8); ctx.lineTo(-k * 0.32, k * 0.8); ctx.lineTo(-k * 0.42, k * 0.15); ctx.closePath();
            ctx.fillStyle = col; ctx.fill(); ctx.strokeStyle = '#050a14'; ctx.lineWidth = 0.8; ctx.stroke(); ctx.restore();
          } else if (kmpp < 2.5) {
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.strokeStyle = col; ctx.lineWidth = 1.3; ctx.stroke();
          } else {
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fillStyle = col; ctx.fill();
          }
          if (kmpp < 0.5 && sh.name) label(sh.name, x, y, '500 9px IBM Plex Mono, monospace', col, 8, 3);
        }
      }
      // aircraft (adsb.lol): an arrow along the track; the Norwegian group white, Norse green
      if (over.planes) {
        const k = (zoom > 1.9 ? 5.5 : zoom > 1.3 ? 4.8 : 4.2) * Math.min(zf, 1.5);
        for (const pl of planes) {
          if (!visible([pl.lon, pl.lat])) { pl.px = null; continue; }
          const [x, y] = proj([pl.lon, pl.lat]);
          if (!onScreen(x, y)) { pl.px = null; continue; }
          pl.px = [x, y];
          if (kmpp < 3) label(pl.callsign || pl.reg || '', x, y, '500 9px IBM Plex Mono, monospace',
                               pl.ticker === 'NORSE' ? 'rgba(67,224,151,0.95)' : 'rgba(240,244,250,0.92)', 8, 4);
          const col = pl.ticker === 'NORSE' ? '67,224,151' : '240,244,250';
          ctx.save(); ctx.translate(x, y); ctx.rotate(((pl.track || 0) * Math.PI) / 180);
          ctx.beginPath(); ctx.moveTo(0, -k); ctx.lineTo(k * 0.62, k * 0.78); ctx.lineTo(0, k * 0.32); ctx.lineTo(-k * 0.62, k * 0.78); ctx.closePath();
          ctx.fillStyle = `rgba(${col},0.95)`; ctx.fill(); ctx.strokeStyle = '#050a14'; ctx.lineWidth = 0.9; ctx.stroke(); ctx.restore();
        }
      }
      // market beacons
      if (over.beacons) {
        for (const b of beacons) {
          if (!visible([b.lon, b.lat])) { b.px = null; continue; }
          const [x, y] = proj([b.lon, b.lat]); b.px = [x, y];
          const up = (b.chg || 0) >= 0;
          const col = up ? '67,224,151' : '240,96,96';
          const inten = clamp(0.45 + Math.abs(b.z || 0) * 0.25, 0.45, 1);
          if (b.open) {
            const ph = REDUCE ? 0.5 : (s * 0.8 + b.ph) % 1;
            ctx.beginPath(); ctx.arc(x, y, 3 + ph * 9, 0, Math.PI * 2);
            ctx.strokeStyle = `rgba(${col},${(0.6 * (1 - ph)).toFixed(3)})`; ctx.lineWidth = 1; ctx.stroke();
          }
          const gg = ctx.createRadialGradient(x, y, 0, x, y, 10);
          gg.addColorStop(0, `rgba(${col},${(0.45 * inten).toFixed(3)})`); gg.addColorStop(1, `rgba(${col},0)`);
          ctx.fillStyle = gg; ctx.beginPath(); ctx.arc(x, y, 10, 0, Math.PI * 2); ctx.fill();
          ctx.beginPath(); ctx.arc(x, y, 2.6, 0, Math.PI * 2);
          ctx.fillStyle = `rgba(${col},${inten.toFixed(3)})`; ctx.fill();
          if (zoom > 1.3) label(`${b.city} ${b.chgTxt}`, x, y, '500 9px IBM Plex Mono, monospace', 'rgba(210,222,240,0.88)', 7, -5);
        }
      }
      // place names (Natural Earth): a label appears at the zoom where it belongs, after the markers' own labels
      if (places.length && zoom > 2) {
        const lz = Math.log2(R / 40.7) + 0.5;     // our scale as a web map's zoom (+½: those are Mercator, stretched up north)
        for (const pl of places) {
          if (pl[3] > lz) break;                                                // sorted by min_zoom
          if (!visible([pl[1], pl[2]])) continue;
          const [x, y] = proj([pl[1], pl[2]]);
          if (!onScreen(x, y)) continue;
          const cap = pl[4] === 1;
          if (label(pl[0], x, y, `${cap ? 600 : 500} ${cap ? 10.5 : 9.5}px IBM Plex Mono, monospace`,
                    cap ? 'rgba(236,241,248,0.92)' : 'rgba(196,208,226,0.82)', 5, 3)) {
            ctx.beginPath(); ctx.arc(x, y, cap ? 2.2 : 1.6, 0, Math.PI * 2);
            ctx.fillStyle = cap ? 'rgba(236,241,248,0.9)' : 'rgba(196,208,226,0.75)'; ctx.fill();
          }
        }
      }
      // hovered country outline
      if (hoverKey) {
        const L = LOD[use] || LOD['110m'];
        const gr = L && L.groups.find((x) => x.f.key === hoverKey);
        if (gr) {
          ctx.beginPath();
          for (const e of gr.edges) if (inWin(win, e.bb)) path(e.g);
          ctx.strokeStyle = 'rgba(245,166,35,0.95)'; ctx.lineWidth = 1.3; ctx.stroke();
        }
      }
      if (hooks.onView) hooks.onView(zoom, 6371 / R, zoomTo, ZMAX);
      const ta = zoomTo > 1.02 ? 'none' : '';
      if (canvas.style.touchAction !== ta) canvas.style.touchAction = ta;
      // rim light
      ctx.beginPath(); path({ type: 'Sphere' }); ctx.strokeStyle = 'rgba(79,195,247,0.28)'; ctx.lineWidth = 1; ctx.stroke();
    }
    function bboxOf(c) {                  // [minLon, minLat, maxLon, maxLat] of a ring or a line
      let a = 360, b = 90, x2 = -360, y2 = -90;
      for (const [x, y] of c) { if (x < a) a = x; if (x > x2) x2 = x; if (y < b) b = y; if (y > y2) y2 = y; }
      return [a, b, x2, y2];
    }
    // A zoomed-in frame should only project what is near the view. Big polygons (Norway's mainland is 7,900 points in
    // the 10m data) are cut into tiles by bisection (≤ 300 points or 2° a tile), clipping in lon/lat; the cut edges are
    // densified every 0.1° so neighbouring tiles meet without a seam. Tiles are only filled: the outlines (coasts, the
    // hover outline, borders) are the original rings in runs of ≤ 200 points.
    function clipHalf(ring, ax, v, below) {   // Sutherland–Hodgman against one line, lon (ax 0) or lat (ax 1) = v
      const n = ring.length - 1, out = [];   // rings are closed: the last point repeats the first
      if (n < 3) return null;
      const ins = (p) => (below ? p[ax] <= v : p[ax] >= v);
      const cut = (a, b) => {
        const t = (v - a[ax]) / (b[ax] - a[ax]), q = [a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])];
        q[ax] = v; return q;
      };
      for (let i = 0; i < n; i++) {
        const cur = ring[i], prev = ring[(i + n - 1) % n];
        if (ins(cur)) { if (!ins(prev)) out.push(cut(prev, cur)); out.push(cur); }
        else if (ins(prev)) out.push(cut(prev, cur));
      }
      if (out.length < 3) return null;
      const dense = [];                      // along the cut line, a point every 0.5°
      for (let i = 0; i < out.length; i++) {
        const a = out[i], b = out[(i + 1) % out.length];
        dense.push(a);
        if (a[ax] === v && b[ax] === v) {     // an edge along this cut
          const o = 1 - ax, k = Math.floor(Math.abs(b[o] - a[o]) / 0.5);
          for (let j = 1; j < k; j++) { const q = [0, 0]; q[ax] = v; q[o] = a[o] + ((b[o] - a[o]) * j) / k; dense.push(q); }
        }
      }
      dense.push(dense[0]);
      return dense;
    }
    function ringArea(r) { let a = 0; for (let i = 0; i < r.length - 1; i++) a += r[i][0] * r[i + 1][1] - r[i + 1][0] * r[i][1]; return a / 2; }
    function tile(rings, bb, sign, out, depth) {
      let n = 0;
      for (const r of rings) n += r.length;
      const w = bb[2] - bb[0], h = bb[3] - bb[1];
      if (n <= 300 || (w <= 2 && h <= 2) || depth > 18) { out.push({ bb, g: { type: 'Polygon', coordinates: rings } }); return; }
      const ax = w >= h ? 0 : 1, mid = (bb[ax] + bb[ax + 2]) / 2;
      for (const below of [true, false]) {
        const outer = clipHalf(rings[0], ax, mid, below);
        if (!outer || Math.sign(ringArea(outer)) !== sign || Math.abs(ringArea(outer)) < 1e-9) continue;
        const rs = [outer];
        for (let i = 1; i < rings.length; i++) { const c = clipHalf(rings[i], ax, mid, below); if (c) rs.push(c); }
        tile(rs, bboxOf(outer), sign, out, depth + 1);
      }
    }
    function runsOf(line, out) {
      for (let i = 0; i < line.length - 1; i += 199) {
        const seg = line.slice(i, Math.min(line.length, i + 200));
        if (seg.length > 1) out.push({ bb: bboxOf(seg), g: { type: 'LineString', coordinates: seg } });
      }
    }
    // Fast path for land wholly on the near side: each point's unit vector is kept (once, when first drawn) and turned
    // with one 3 × 3 matrix a frame instead of going through d3's stream (≈ 1 µs a point). What may cross the limb still
    // goes through d3, which clips it.
    const D2R = Math.PI / 180;
    function xyzOf(rings) {
      return rings.map((r) => {
        const a = new Float64Array(r.length * 3);
        for (let i = 0; i < r.length; i++) {
          const l = r[i][0] * D2R, f = r[i][1] * D2R, cf = Math.cos(f);
          a[i * 3] = cf * Math.cos(l); a[i * 3 + 1] = cf * Math.sin(l); a[i * 3 + 2] = Math.sin(f);
        }
        return a;
      });
    }
    let FM = null;                         // this frame's matrix: the screen position of a unit vector
    function frameMatrix() {
      const r = d3.geoRotation([rot[0], rot[1], 0]);
      const col = (ll) => { const q = r(ll), l = q[0] * D2R, f = q[1] * D2R; return [Math.cos(f) * Math.cos(l), Math.cos(f) * Math.sin(l), Math.sin(f)]; };
      const ex = col([0, 0]), ey = col([90, 0]), ez = col([0, 90]);   // where the axes go; orthographic: x' = y, y' = z
      const [tx, ty] = proj.translate(), k = proj.scale();
      FM = [ex[1] * k, ey[1] * k, ez[1] * k, tx, -ex[2] * k, -ey[2] * k, -ez[2] * k, ty, ex[0], ey[0], ez[0]];     // the last three: towards the reader
    }
    const LANE_STEP = 0.5;
    function beadLine(pts) {               // a lane as unit vectors, one every half degree along it
      const out = []; let at = 0;          // at: how far into this leg the next one falls
      for (let i = 1; i < pts.length; i++) {
        const len = d3.geoDistance(pts[i - 1], pts[i]) / D2R, go = d3.geoInterpolate(pts[i - 1], pts[i]);
        for (; at <= len; at += LANE_STEP) { const [l, f] = go(at / len), c = Math.cos(f * D2R); out.push(c * Math.cos(l * D2R), c * Math.sin(l * D2R), Math.sin(f * D2R)); }
        at -= len;
      }
      return Float64Array.from(out);
    }
    function fastRings(g, rings, closed) {
      const [a0, a1, a2, tx, b0, b1, b2, ty] = FM;
      for (const a of rings) {
        let lx = 0, ly = 0;
        for (let i = 0, n = a.length; i < n; i += 3) {
          const x = tx + a0 * a[i] + a1 * a[i + 1] + a2 * a[i + 2], y = ty + b0 * a[i] + b1 * a[i + 1] + b2 * a[i + 2];
          if (i === 0) { g.moveTo(x, y); lx = x; ly = y; }
          else if (Math.abs(x - lx) + Math.abs(y - ly) >= 0.6) { g.lineTo(x, y); lx = x; ly = y; }
        }
        if (closed) g.closePath();
      }
    }
    // a box's centre and a generous radius (radians), to drop what is on the far side of the globe
    function capOf(bb) {
      const c = [(bb[0] + bb[2]) / 2, (bb[1] + bb[3]) / 2];
      const r = (Math.hypot((bb[2] - bb[0]) * Math.cos((Math.min(Math.abs(bb[1]), Math.abs(bb[3])) * Math.PI) / 180), bb[3] - bb[1]) / 2) * (Math.PI / 180);
      return { c, r: Math.min(Math.PI, r * 1.05 + 0.002) };
    }
    function mkGroup(f, cut) {           // each polygon whole, and cut into tiles when it is big
      const coords = f.geometry.type === 'MultiPolygon' ? f.geometry.coordinates : [f.geometry.coordinates];
      const polys = [], edges = [];
      for (const poly of coords) {
        const bb = bboxOf(poly[0]);
        let n = 0;
        for (const r of poly) { n += r.length; runsOf(r, edges); }
        const P = { bb, cap: capOf(bb), g: { type: 'Polygon', coordinates: poly }, tiles: null };
        if (cut && n > 300) {
          let tp = poly, tb = bb;
          if (bb[2] - bb[0] >= 180) {        // across the date line (Russia): tile it in 0…360° (d3 takes 190° as −170°)
            const sh = poly.map((r) => r.map((q) => (q[0] < 0 ? [q[0] + 360, q[1]] : q)));
            const b2 = bboxOf(sh[0]);
            if (b2[2] - b2[0] < 180) { tp = sh; tb = b2; } else tp = null;
          }
          if (tp) { P.tiles = []; tile(tp, tb, Math.sign(ringArea(tp[0])), P.tiles, 0); }
        }
        polys.push(P);
      }
      const bb = polys.reduce((u, p) => [Math.min(u[0], p.bb[0]), Math.min(u[1], p.bb[1]), Math.max(u[2], p.bb[2]), Math.max(u[3], p.bb[3])], [360, 90, -360, -90]);
      return { f, bb, polys, edges };
    }
    function meshRuns(borderMesh) {
      const lines = [];
      if (borderMesh) for (const l of borderMesh.type === 'MultiLineString' ? borderMesh.coordinates : [borderMesh.coordinates]) runsOf(l, lines);
      return lines;
    }
    const mkLOD = (features, borderMesh) => ({ groups: features.map((f) => mkGroup(f, false)), lines: meshRuns(borderMesh) });
    async function mkLODSliced(features, borderMesh) {   // the same, in slices of ~10 ms so a phone never freezes
      const groups = [];
      let t = performance.now();
      for (const f of features) {
        groups.push(mkGroup(f, true));
        if (performance.now() - t > 10) { await new Promise((r) => setTimeout(r, 0)); t = performance.now(); }
      }
      return { groups, lines: meshRuns(borderMesh) };
    }
    const spanOf = (w) => (w ? w.latHi - w.latLo : 180);
    // by km per pixel, so a phone and a desktop switch at the same sharpness
    const lodFor = (z, w) => { const k = 6371 / R; return k < 1.8 && LOD['10m'] && spanOf(w) < 30 ? '10m' : k < 12 && LOD['50m'] ? '50m' : '110m'; };
    let drawnLOD = '110m';
    const coarser = (n) => (n === '10m' && LOD['50m'] ? '50m' : '110m');
    function viewWin(cx, cy) {            // the lon/lat box the canvas shows, or null when the whole disc is in view
      const far = Math.max(Math.hypot(cx, cy), Math.hypot(W - cx, cy), Math.hypot(cx, H - cy), Math.hypot(W - cx, H - cy));
      if (far >= R * 0.97) return null;
      const lon0 = -rot[0], lat0 = -rot[1], rho = (Math.asin(far / R) * 180) / Math.PI + 0.5;
      if (Math.abs(lat0) + rho >= 88) {      // a pole in view: every longitude
        return lat0 > 0 ? { lon0, latLo: lat0 - rho, latHi: 90, dlon: 180 } : { lon0, latLo: -90, latHi: lat0 + rho, dlon: 180 };
      }
      // the canvas's corners and the edge points level with the centre: the box's extremes lie among them
      let lo = 90, hi = -90, dl = 0;
      for (const [x, y] of [[0, 0], [W, 0], [0, H], [W, H], [cx, 0], [cx, H], [0, cy], [W, cy]]) {
        const ll = proj.invert([x, y]);
        if (!ll || !isFinite(ll[0]) || !isFinite(ll[1])) return { lon0, latLo: lat0 - rho, latHi: lat0 + rho, dlon: 180 };
        lo = Math.min(lo, ll[1]); hi = Math.max(hi, ll[1]); dl = Math.max(dl, Math.abs(wrap(ll[0] - lon0)));
      }
      const m = 0.08 * (hi - lo) + 0.02;
      return { lon0, latLo: lo - m, latHi: hi + m, dlon: Math.min(180, dl * 1.08 + m) };
    }
    function inWin(w, bb) {
      if (!w) return true;
      if (bb[3] < w.latLo || bb[1] > w.latHi) return false;
      if (w.dlon >= 180 || bb[2] - bb[0] >= 300) return true;
      const mid = (bb[0] + bb[2]) / 2, half = (bb[2] - bb[0]) / 2;
      return Math.abs((((mid - w.lon0) % 360) + 540) % 360 - 180) <= w.dlon + half;
    }
    function renderLand(name, win) {
      const L = LOD[name] || LOD['110m'];
      if (!landCv) landCv = document.createElement('canvas');
      if (landCv.width !== canvas.width || landCv.height !== canvas.height) { landCv.width = canvas.width; landCv.height = canvas.height; }
      const g = landCv.getContext('2d'), dpr = canvas.width / Math.max(1, W);
      g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, W, H);
      // a path that skips points less than ~0.6 px from the last one it kept: the detailed coasts carry far more
      // vertices than pixels until zoomed in close
      let lx = NaN, ly = NaN;
      const thin = {
        beginPath() { g.beginPath(); }, closePath() { g.closePath(); lx = NaN; },
        moveTo(x, y) { g.moveTo(x, y); lx = x; ly = y; },
        lineTo(x, y) { if (Math.abs(x - lx) + Math.abs(y - ly) < 0.6) return; g.lineTo(x, y); lx = x; ly = y; },
        arc(x, y, r, a0, a1) { g.arc(x, y, r, a0, a1); },
      };
      const p = d3.geoPath(proj, thin);
      g.beginPath(); p(grat); g.strokeStyle = 'rgba(120,160,220,0.07)'; g.lineWidth = 0.6; g.stroke();
      if (win && zoom >= 6) {                // a finer graticule when zoomed in: 2°, then 1°
        const st = zoom >= 15 ? 1 : 2;
        g.beginPath();
        p(d3.geoGraticule().extent([[Math.floor(win.lon0 - win.dlon), Math.max(-89, Math.floor(win.latLo))],
                                    [Math.ceil(win.lon0 + win.dlon), Math.min(89, Math.ceil(win.latHi))]]).step([st, st])());
        g.strokeStyle = 'rgba(120,160,220,0.06)'; g.lineWidth = 0.5; g.stroke();
      }
      if (!L) return;
      const span = spanOf(win);
      const coast = zoom >= 2.5 && span < 60;  // zoomed in, the coastline drawn: land and sea are close in colour
      const tiny = (0.7 / R) * (180 / Math.PI);  // a polygon smaller than ~0.7 px across is skipped
      const big = (bb) => bb[2] - bb[0] > tiny * 2.5 || bb[3] - bb[1] > tiny;
      const ctr = [-rot[0], -rot[1]];
      const near = (cap) => d3.geoDistance(ctr, cap.c) - cap.r < Math.PI / 2;      // not wholly on the far side
      const wlon = win ? 2 * win.dlon : 360;
      frameMatrix();
      const front = (it) => { if (!it.cap) it.cap = capOf(it.bb); return d3.geoDistance(ctr, it.cap.c) + it.cap.r < Math.PI / 2 - 0.01; };
      const poly = (it) => { if (front(it)) fastRings(g, it.xyz || (it.xyz = xyzOf(it.g.coordinates)), true); else p(it.g); };
      const line = (it) => { if (front(it)) fastRings(g, it.xyz || (it.xyz = xyzOf([it.g.coordinates])), false); else p(it.g); };
      for (const gr of L.groups) {
        if (!inWin(win, gr.bb)) continue;
        let any = false;
        g.beginPath();
        for (const P of gr.polys) {
          if (!inWin(win, P.bb) || !big(P.bb) || (!win && !near(P.cap))) continue;
          // a big polygon that crosses the globe's edge, or is much bigger than the view, is drawn from its tiles: those
          // in view, wholly in front ones by the fast path, only the tiles at the edge through d3
          if (P.tiles && (!front(P) || (win && (P.bb[3] - P.bb[1] > 2 * span || P.bb[2] - P.bb[0] > 2 * wlon)))) {
            for (const t of P.tiles) {
              if (win ? !inWin(win, t.bb) : !near(t.cap || (t.cap = capOf(t.bb)))) continue;
              poly(t); any = true;
            }
          } else { poly(P); any = true; }
        }
        if (!any) continue;
        g.fillStyle = fill(gr.f) || '#141b27'; g.fill();
        if (coast) {
          g.beginPath();
          for (const e of gr.edges) if (inWin(win, e.bb) && big(e.bb)) line(e);   // (coasts only drawn with a window)
          g.strokeStyle = 'rgba(150,185,230,0.34)'; g.lineWidth = 0.7; g.stroke();
        }
      }
      g.beginPath();
      for (const ln of L.lines) if (inWin(win, ln.bb) && (win || near(ln.cap || (ln.cap = capOf(ln.bb))))) line(ln);
      g.strokeStyle = 'rgba(170,200,240,0.16)'; g.lineWidth = zoom >= 7 ? 0.8 : 0.55; g.stroke();
    }
    let ui = [], uiAt = -1e9;
    function uiBoxes(now) {
      if (now - uiAt > 500) { uiAt = now; try { ui = hooks.uiBoxes() || []; } catch (_) { ui = []; } }
      return ui.slice();
    }
    const coasting = () => (Math.abs(vx) + Math.abs(vy)) * R > 2.9;   // still gliding after a drag (> 0.05 px a frame)
    const steered = () => !!rotTo || !!anchor || Math.abs(zoomTo / zoom - 1) > 0.002 || coasting() || !!(drag && drag.moved) || pinch != null;
    const moving = (now) => steered() || (spinning && zoom < 1.3 && now - lastTouch > 3500);
    // Zooming in goes toward a point: the place under the cursor (or between two fingers) stays under it while the
    // zoom eases. Zooming out with the wheel or a button goes about the centre.
    let anchor = null;                     // { p: [lon, lat], px: [x, y] }
    const wrap = (d) => ((((d + 180) % 360) + 360) % 360) - 180;
    const near0 = (lon) => rot[0] + wrap(lon - rot[0]);      // a rotation target the short way round
    const pickAt = (px, py) => {           // the place under a pixel, if it is on the near side of the globe
      place();
      const ll = proj.invert([px, py]);
      return ll && isFinite(ll[0]) && isFinite(ll[1]) && d3.geoDistance(ll, [-rot[0], -rot[1]]) < Math.PI / 2 - 0.02 ? ll : null;
    };
    function holdAnchor(a) {               // turn the globe until a's place is back under its pixel
      for (let i = 0; i < 10; i++) {
        place();
        const ll = proj.invert(a.px);
        if (!ll || !isFinite(ll[0]) || !isFinite(ll[1])) return false;
        const dl = wrap(a.p[0] - ll[0]), dp = a.p[1] - ll[1];
        if (Math.abs(dl) < 1e-7 && Math.abs(dp) < 1e-7) break;
        rot[0] -= dl; rot[1] = clamp(rot[1] - dp, -LAT, LAT);
      }
      place();
      return true;
    }
    function zoomAt(px, py, factor) {
      const z1 = clamp(zoomTo * factor, 1, ZMAX);
      if (Math.abs(z1 - zoomTo) < 1e-6) return;
      zoomTo = z1; lastTouch = performance.now(); rotTo = null; vx = vy = 0;
      const ll = factor > 1 ? pickAt(px, py) : null;
      anchor = ll ? { p: ll, px: [px, py] } : null;
      if (REDUCE) { zoom = zoomTo; if (anchor) holdAnchor(anchor); anchor = null; draw(performance.now()); }
      else start();
    }

    function worstStatus(ids) {
      let st = 'normal';
      for (const id of ids) {
        const c = chokes.find((x) => x.portid === id);
        if (!c) continue;
        if (c.status === 'disrupted') return 'disrupted';
        if (c.status === 'surging') st = 'surging';
      }
      return st;
    }

    // Everything here goes by the clock, not by the picture, so the globe turns, glides and zooms at the same pace on a slow
    // machine and a fast one. Thirty pictures a second do for beads and wind; while somebody steers it, sixty if they are cheap.
    function tick(now) {
      raf = requestAnimationFrame(tick);
      if (now - lastDraw < (cost < 9 && steered() ? 15 : 31)) return;
      const dt = Math.min(0.2, (now - (lastDraw || now)) / 1000), f = dt * 30;       // f: how many thirtieths of a second have passed
      const share = (k) => 1 - Math.pow(1 - k, f);
      lastDraw = now;
      let zt = zoomTo;
      const idle = spinning && zoom < 1.3 && now - lastTouch > 3500 && !rotTo && !drag && !coasting();
      turn = idle ? turn + (1 - turn) * share(0.05) : 0;                 // the idle spin gets up to speed gently
      if (rotTo) {
        const d0 = rotTo[0] - rot[0], d1 = rotTo[1] - rot[1], left = Math.hypot(d0, d1);
        if (left * R < 17) { rot = rotTo.slice(); rotTo = null; }          // within ~0.3 px
        else {
          const step = Math.min(share(0.12) * left, 25 * f / zoom);          // never more than a slice of the view at a time
          rot[0] += (d0 / left) * step; rot[1] += (d1 / left) * step;
          zt = Math.min(zoomTo, Math.max(1, 40 / (left - step)));          // far to go: pull back first, dive in on arrival
        }
      } else if (coasting() && !(drag && drag.moved) && !pinch) {          // a fling glides on once the pointer lets go
        const k = Math.pow(zoom < 2 ? 0.93 : 0.88, f);
        rot[0] += vx * f; rot[1] = clamp(rot[1] + vy * f, -LAT, LAT); vx *= k; vy *= k;
      } else if (idle) {
        rot[0] += 3.2 * dt * turn;
      }
      zoom = Math.abs(zt / zoom - 1) < 0.002 ? zt : Math.exp(Math.log(zoom) + (Math.log(zt) - Math.log(zoom)) * share(0.2));
      if (anchor) { if (!holdAnchor(anchor) || zoom === zoomTo) anchor = null; }
      const t1 = performance.now();
      draw(now);
      cost += (performance.now() - t1 - cost) * 0.08;
    }
    function start() {
      if (REDUCE || document.hidden || !inView) { draw(performance.now()); return; }
      if (!raf) raf = requestAnimationFrame(tick);
    }
    function stop() { if (raf) { cancelAnimationFrame(raf); raf = 0; } }

    // ── hit-testing ──
    function hit(px, py) {
      const near = (arr, lim) => {
        let best = null, bd = lim;
        for (const m of arr) {
          if (!m.px) continue;
          const d = Math.hypot(px - m.px[0], py - m.px[1]);
          if (d < bd) { bd = d; best = m; }
        }
        return best;
      };
      const lim = COARSE ? 16 : 9;
      if (over.hazards) { const h = near(hazards, lim); if (h) return { kind: 'hazard', item: h }; }
      if (over.wells) { const w = near(wells, lim); if (w) return { kind: 'well', item: w }; }
      if (over.assets) { const a = near(assets, lim); if (a) return { kind: 'asset', item: a }; }
      if (over.planes) { const p = near(planes, lim); if (p) return { kind: 'plane', item: p }; }
      if (over.farms) { const f = near(farms, lim * 0.8); if (f) return { kind: 'farm', item: f }; }
      if (over.ships) { const v = near(ships, lim * 0.8); if (v) return { kind: 'ship', item: v }; }
      if (over.fleet) { const v = near(fleet, COARSE ? 13 : 6); if (v) return { kind: 'fleet', item: v }; }
      if (over.choke) { const c = near(chokes, lim); if (c) return { kind: 'choke', item: c }; }
      if (over.beacons) { const b = near(beacons, lim); if (b) return { kind: 'beacon', item: b }; }
      if (over.quakes) { const q = near(quakes, lim); if (q) return { kind: 'quake', item: q }; }
      const ll = proj.invert([px, py]);
      if (!ll || d3.geoDistance(ll, [-rot[0], -rot[1]]) > Math.PI / 2) return null;
      if (sky && sky.on.heat) { const q = sky.heatAt(ll[0], ll[1], (COARSE ? 11 : 6) / (R * Math.PI / 180)); if (q) return { kind: 'heat', item: q }; }
      const L = LOD[drawnLOD] || LOD['110m'];
      if (!L) return null;
      const inBB = (bb) => ll[1] >= bb[1] - 0.01 && ll[1] <= bb[3] + 0.01 && ((((ll[0] - bb[0] + 0.01) % 360) + 360) % 360) <= bb[2] - bb[0] + 0.02;
      for (const gr of L.groups) {
        if (!inBB(gr.bb)) continue;
        for (const P of gr.polys) if (inBB(P.bb) && d3.geoContains(P.g, ll)) return { kind: 'country', item: gr.f, ll };
      }
      return null;
    }

    // ── pointer interaction ──
    let drag = null, pinch = null, engaged = false;
    const pts = new Map();                 // pointers down on the canvas, for a two-finger pinch
    canvas.addEventListener('pointerdown', (e) => {
      engaged = true;
      pts.set(e.pointerId, [e.clientX, e.clientY]);
      const r = canvas.getBoundingClientRect();
      if (pts.size === 2) {                // a second finger: pinch to zoom, the place between the fingers follows them
        const [a, b] = [...pts.values()];
        const m = [(a[0] + b[0]) / 2 - r.left, (a[1] + b[1]) / 2 - r.top];
        pinch = { d0: Math.hypot(a[0] - b[0], a[1] - b[1]) || 1, z0: zoom, p: pickAt(m[0], m[1]) };
        zoomTo = zoom; anchor = null; rotTo = null; vx = vy = 0;
        drag = null; canvas.classList.remove('dragging');
        return;
      }
      drag = { x: e.clientX, y: e.clientY, x0: e.clientX, y0: e.clientY, moved: false, id: e.pointerId,
               p: pickAt(e.clientX - r.left, e.clientY - r.top) };
      lastTouch = performance.now(); vx = vy = 0; rotTo = null; anchor = null;
    });
    const endPointer = (e) => { pts.delete(e.pointerId); if (pts.size < 2) pinch = null; };
    canvas.addEventListener('pointercancel', endPointer);
    window.addEventListener('pointerup', endPointer);
    canvas.addEventListener('pointermove', (e) => {
      if (!pinch || !pts.has(e.pointerId)) return;
      pts.set(e.pointerId, [e.clientX, e.clientY]);
      const [a, b] = [...pts.values()], d = Math.hypot(a[0] - b[0], a[1] - b[1]) || 1;
      const r = canvas.getBoundingClientRect();
      zoom = zoomTo = clamp(pinch.z0 * d / pinch.d0, 1, ZMAX);
      if (pinch.p) holdAnchor({ p: pinch.p, px: [(a[0] + b[0]) / 2 - r.left, (a[1] + b[1]) / 2 - r.top] });
      lastTouch = performance.now();
      if (!raf) draw(performance.now());
    });
    // Safari's trackpad pinch arrives as gesture events; on an iPhone the same events come with the fingers' pointer
    // events (the pinch above handles those), so there they only stop the page from zooming
    let gesture = null;
    canvas.addEventListener('gesturestart', (e) => { e.preventDefault(); gesture = pts.size ? null : { s: 1 }; });
    canvas.addEventListener('gesturechange', (e) => {
      e.preventDefault();
      if (!gesture) return;
      const r = canvas.getBoundingClientRect();
      zoomAt(e.clientX - r.left, e.clientY - r.top, e.scale / gesture.s);
      gesture.s = e.scale;
    });
    canvas.addEventListener('gestureend', () => { gesture = null; });
    // the wheel zooms once the globe is in use (a click or a drag on it), or always with a pinch on a trackpad
    // (ctrl + wheel) or ⌘/Ctrl held; otherwise the page scrolls and a hint says how
    canvas.addEventListener('wheel', (e) => {
      if (gesture) { e.preventDefault(); return; }
      if (!(engaged || zoomTo > 1.02 || e.ctrlKey || e.metaKey)) { if (hooks.onHint) hooks.onHint(); return; }
      const dy = e.deltaMode === 1 ? e.deltaY * 16 : e.deltaMode === 2 ? e.deltaY * 400 : e.deltaY;
      if (dy > 0 && zoomTo <= 1.0001 && !e.ctrlKey) return;  // all the way out: the wheel scrolls the page again
      e.preventDefault();
      const r = canvas.getBoundingClientRect();
      zoomAt(e.clientX - r.left, e.clientY - r.top, Math.exp(-clamp(dy, -240, 240) * (e.ctrlKey ? 0.012 : 0.003)));
    }, { passive: false });
    canvas.closest('.hero') && canvas.closest('.hero').addEventListener('pointerleave', () => { engaged = false; });
    window.addEventListener('pointermove', (e) => {
      const r = canvas.getBoundingClientRect();
      if (pinch) return;
      if (drag && e.pointerId === drag.id) {
        const dx = e.clientX - drag.x, dy = e.clientY - drag.y;
        if (!drag.moved && Math.hypot(e.clientX - drag.x0, e.clientY - drag.y0) > 4) {
          drag.moved = true; canvas.classList.add('dragging');
          try { canvas.setPointerCapture(e.pointerId); } catch (_) {}
          hooks.onHover(null);
        }
        if (drag.moved) {
          const r0 = rot.slice();
          // zoomed in, the place you grabbed stays under the pointer (a map); at the whole globe, a spin
          if (!(zoom >= 2 && drag.p && holdAnchor({ p: drag.p, px: [e.clientX - r.left, e.clientY - r.top] }))) {
            const k = 1 / (R * D2R);                                       // the middle of the globe follows the hand, on any screen, near the poles too
            rot[0] += dx * k / Math.max(0.3, Math.cos(rot[1] * D2R)); rot[1] = clamp(rot[1] - dy * k, -LAT, LAT);
          }
          const tnow = performance.now(), per = 33 / Math.max(8, tnow - (drag.t || tnow - 33));   // per frame, not per event
          vx = clamp((rot[0] - r0[0]) * per * 0.5, -6, 6); vy = clamp((rot[1] - r0[1]) * per * 0.5, -6, 6);
          drag.x = e.clientX; drag.y = e.clientY; drag.t = tnow; lastTouch = tnow;
          if (!raf) draw(performance.now());
        }
        return;
      }
      if (e.target !== canvas) return;
      const px = e.clientX - r.left, py = e.clientY - r.top;
      const h = hit(px, py);
      const key = h && h.kind === 'country' ? h.item.key : null;
      if (key !== hoverKey) { hoverKey = key; if (!raf) draw(performance.now()); }
      if (h) lastTouch = performance.now();
      hooks.onHover(h, px, py);
    });
    window.addEventListener('pointerup', (e) => {
      if (!drag || e.pointerId !== drag.id) return;
      const wasMoved = drag.moved;
      if (!drag.t || performance.now() - drag.t > 90) vx = vy = 0;          // it stopped before letting go: no fling
      canvas.classList.remove('dragging');
      if (!wasMoved) {
        const r = canvas.getBoundingClientRect();
        const h = hit(e.clientX - r.left, e.clientY - r.top);
        if (h) hooks.onClick(h);
      }
      drag = null;
    });
    canvas.addEventListener('pointerleave', () => { if (!drag) { hoverKey = null; hooks.onHover(null); if (!raf) draw(performance.now()); } });
    canvas.addEventListener('dblclick', (e) => {        // ×2.5 toward the point; with shift, back out
      const r = canvas.getBoundingClientRect();
      zoomAt(e.clientX - r.left, e.clientY - r.top, e.shiftKey ? 1 / 2.5 : 2.5);
    });
    canvas.tabIndex = 0;
    canvas.addEventListener('keydown', (e) => {
      const k = { ArrowLeft: [8, 0], ArrowRight: [-8, 0], ArrowUp: [0, -6], ArrowDown: [0, 6] }[e.key];
      if (k) { e.preventDefault(); const f = 1 / Math.sqrt(zoom); rot[0] += k[0] * f; rot[1] = clamp(rot[1] + k[1] * f, -LAT, LAT); lastTouch = performance.now(); draw(performance.now()); }
      const [mx, my] = proj.translate();
      if (e.key === '+' || e.key === '=') zoomAt(mx, my, 1.6);
      if (e.key === '-') zoomAt(mx, my, 1 / 1.6);
      if (e.key === '0') api.home();
    });

    let rz = 0;
    window.addEventListener('resize', () => { clearTimeout(rz); rz = setTimeout(resize, 150); });
    if ('IntersectionObserver' in window) {
      new IntersectionObserver((es) => { for (const e of es) inView = e.isIntersecting; inView ? start() : stop(); },
        { rootMargin: '60px' }).observe(canvas);
    }
    document.addEventListener('visibilitychange', () => (document.hidden ? stop() : start()));
    resize();

    const api = {
      setWorld(features, borderMesh) { feats = features; mesh = borderMesh; LOD['110m'] = mkLOD(features, borderMesh); landKey = ''; draw(performance.now()); start(); },
      async setLOD(name, features, borderMesh) {
        const t1 = performance.now();
        LOD[name] = await mkLODSliced(features, borderMesh);
        slowMs['build' + name] = performance.now() - t1;
        landKey = ''; draw(performance.now());
      },
      setPlaces(list) { places = list || []; draw(performance.now()); },
      setFill(fn) { fill = fn; fillVer++; draw(performance.now()); },
      zoomBy(f) { const [mx, my] = proj.translate(); zoomAt(mx, my, f); },
      home() { zoomTo = 1; anchor = null; rotTo = [rot[0], -30]; lastTouch = performance.now(); if (REDUCE) { zoom = 1; rot = rotTo.slice(); rotTo = null; draw(performance.now()); } else start(); },
      get zoom() { return zoom; },
      pick: (x, y) => pickAt(x, y),                             // test hooks: the place under a pixel, the land detail
      get detail() { return { loaded: Object.keys(LOD).filter((k) => LOD[k]), ms: Object.assign({}, slowMs), places: places.length }; },
      get fleet() { return fleet; },
      get state() { return { pts: pts.size, pinch: !!pinch, drag: !!drag, anchor: !!anchor, engaged }; },
      setMarkers(m) {
        const ph = () => Math.random();
        if (m.chokes) chokes = m.chokes.map((c) => Object.assign({ ph: ph() }, c));
        if (m.hazards) hazards = m.hazards.map((h) => Object.assign({ ph: ph() }, h));
        if (m.beacons) beacons = m.beacons.map((b) => Object.assign({ ph: ph() }, b));
        if (m.hots) hots = m.hots.map((h) => Object.assign({ ph: ph() }, h));
        if (m.assets) assets = m.assets.map((a) => Object.assign({ ph: ph() }, a));
        if (m.ships) ships = m.ships.slice();
        if (m.farms) farms = m.farms.slice();
        if (m.fleet) { fleet = m.fleet.slice(); fleetOn = null; }
        if (m.planes) planes = m.planes.slice();
        if (m.quakes) quakes = m.quakes.map((q) => Object.assign({ ph: ph(), days: (Date.now() - new Date(q.at)) / 864e5 }, q)).filter((q) => q.days < 7.5).sort((a, b) => a.mag - b.mag);
        if (m.wells) wells = m.wells.slice();
        draw(performance.now());
      },
      setOverlay(k, v) { over[k] = v; draw(performance.now()); },
      showWay(f) { if (f === fleetOn) return; fleetOn = f; if (f) f.t0 = performance.now(); if (!raf) draw(performance.now()); },
      setSky(x) { sky = x; draw(performance.now()); },
      overlays: over,
      focus(lonlat, z = 1.6) { rotTo = [near0(-lonlat[0]), clamp(-lonlat[1], -LAT, LAT)]; zoomTo = clamp(z, 1, ZMAX); anchor = null; lastTouch = performance.now();
        if (REDUCE) { rot = rotTo.slice(); rotTo = null; zoom = zoomTo; draw(performance.now()); } else start(); },
      redraw() { draw(performance.now()); },
      point(l) { return visible(l) ? proj(l) : null; },        // where a place is on the canvas now, or null behind the globe (assets/watch.js)
    };
    return api;
  }

  /* ── globe layers ── */
  const BASE_LAND = '#18212f';
  function seqScale(color, gamma = 0.8) {
    const it = d3.interpolateLab('#1c2636', color);
    return (t) => it(Math.pow(clamp(t, 0, 1), gamma));
  }
  function divScale(neg, pos) {
    const a = d3.interpolateLab('#2c3444', neg), b = d3.interpolateLab('#2c3444', pos);
    return (t) => (t < 0 ? a(Math.min(1, -t)) : b(Math.min(1, t)));
  }
  const LAYERS = {
    plain: { label: 'Nothing', title: '', sub: '', kind: 'seq', get: () => null, domain: [0, 1], scale: () => BASE_LAND, ticks: [], fmt: () => '' },      // the weather and the cases do the talking (28 Dec 2026)
    tension: { label: 'Tension', title: 'Violence share of news coverage', sub: 'GDELT · 7 days', kind: 'seq',
      get: (d) => d.tension && d.tension.tension, domain: [0, 100], scale: seqScale('#b9453f', 1.8),
      ticks: [[0, '0'], [50, '50'], [100, '100']], fmt: (v) => fmt(v, 0) + '/100' },
    policy: { label: 'Policy rate', title: 'Central bank policy rate', sub: 'BIS · Norges Bank', kind: 'seq',
      get: (d) => d.policy && d.policy.rate, domain: [0, 15], scale: seqScale('#6fd0ff', 0.7),
      ticks: [[0, '0%'], [5, '5%'], [10, '10%'], [15, '15%+']], fmt: (v) => fmt(v, 2) + '%' },
    real: { label: 'Real rate', title: 'Real policy rate (policy − inflation)', sub: 'IMF ' + YEAR + ' inflation', kind: 'div',
      get: (d) => d.real_rate, domain: [-6, 6], scale: divScale('#f5a623', '#6fd0ff'),
      ticks: [[-6, '−6'], [0, '0'], [6, '+6 pp']], fmt: (v) => sgn(v, 2, ' pp') },
    inflation: { label: 'Inflation', title: 'Consumer price inflation', sub: 'IMF WEO ' + YEAR, kind: 'seq',
      get: (d) => d.macro && d.macro.inflation && d.macro.inflation[YEAR], domain: [0, 12], scale: seqScale('#ffb13b', 0.8),
      ticks: [[0, '0%'], [6, '6%'], [12, '12%+']], fmt: (v) => fmt(v, 1) + '%' },
    growth: { label: 'GDP growth', title: 'Real GDP growth', sub: 'IMF WEO ' + YEAR, kind: 'div',
      get: (d) => d.macro && d.macro.gdp_growth && d.macro.gdp_growth[YEAR], domain: [-5, 7], mid: 0,
      scale: divScale('#f06060', '#43e097'), ticks: [[-5, '−5%'], [0, '0'], [7, '+7%']], fmt: (v) => sgn(v, 1, '%') },
    fx: { label: 'Currency 1M', title: 'Currency vs USD, 1 month', sub: 'Yahoo · + = stronger', kind: 'div',
      get: (d) => d.fx && d.fx.strength_1m, domain: [-5, 5], scale: divScale('#f06060', '#43e097'),
      ticks: [[-5, '−5%'], [0, '0'], [5, '+5%']], fmt: (v) => sgn(v, 2, '%') },
    equity: { label: 'Equities 1M', title: 'Main equity index, 1 month', sub: 'Yahoo', kind: 'div',
      get: (d) => d.equity && d.equity.chg_1m, domain: [-8, 8], scale: divScale('#f06060', '#43e097'),
      ticks: [[-8, '−8%'], [0, '0'], [8, '+8%']], fmt: (v) => sgn(v, 2, '%') },
    sanctions: { label: 'Sanctions', title: 'Active OFAC SDN entries linked', sub: 'address · nationality · flag', kind: 'log',
      get: (d) => d.sanctions && d.sanctions.listed, domain: [1, 5000], scale: seqScale('#e0609f', 0.9),
      ticks: [[1, '1'], [70, '70'], [5000, '5k']], fmt: (v) => fmt(v, 0) + ' entries' },
  };
  function layerColor(L, v) {
    if (!isNum(v)) return null;
    if (L.kind === 'seq') return L.scale((v - L.domain[0]) / (L.domain[1] - L.domain[0]));
    if (L.kind === 'log') return v <= 0 ? null : L.scale(Math.log(v) / Math.log(L.domain[1]));
    const mid = L.mid || 0;
    return L.scale(v >= mid ? (v - mid) / (L.domain[1] - mid) : -(mid - v) / (mid - L.domain[0]));
  }

  let GLOBE = null, SKY = null, LAYER = 'plain', FEATS = [];
  const ATLAS = 'https://cdn.jsdelivr.net/npm/world-atlas@2.0.2/';
  const TOPO_URL = ATLAS + 'countries-110m.json';
  const MAC = /Mac|iP(hone|ad|od)/i.test(navigator.platform || '');
  const NAME_KEY = { 'Kosovo': 'XK', 'N. Cyprus': 'CY', 'Somaliland': 'SO' };

  async function initGlobe() {
    const status = $('#globeStatus');
    if (!window.d3 || !window.topojson) { status.textContent = 'Globe unavailable (map libraries blocked)'; return; }
    const canvas = $('#globeCanvas');
    GLOBE = makeGlobe(canvas, { onHover: globeHover, onClick: globeClick, needLOD, needPlaces, onView: globeView, onHint: globeHint,
                                uiBoxes: globeUiBoxes });
    window.__globe = GLOBE;                                   // for headless checks
    if (window.Sky) { SKY = window.__sky = Sky.create({ reduce: REDUCE, phone: innerWidth < 700, api, onLoad: () => { skyToggles(); GLOBE.redraw(); } }); GLOBE.setSky(SKY); setTimeout(() => SKY.load(), 900); }
    buildLayerButtons();
    buildToggles();
    buildZoom();
    try {
      const topo = await (await fetch(TOPO_URL)).json();
      const fc = topojson.feature(topo, topo.objects.countries);
      const mesh = topojson.mesh(topo, topo.objects.countries, (a, b) => a !== b);
      FEATS = fc.features.filter((f) => f.properties.name !== 'Antarctica').map((f) => {
        f.key = f.id || NAME_KEY[f.properties.name] || f.properties.name;
        // label/pulse anchor: centroid of the largest polygon (MultiPolygon-safe)
        let geom = f.geometry;
        if (geom.type === 'MultiPolygon') {
          let best = null, ba = -1;
          for (const poly of geom.coordinates) {
            const a = d3.geoArea({ type: 'Polygon', coordinates: poly });
            if (a > ba) { ba = a; best = poly; }
          }
          geom = { type: 'Polygon', coordinates: best };
        }
        f.c = d3.geoCentroid(geom);
        return f;
      });
      GLOBE.setWorld(FEATS, mesh);
      status.style.display = 'none';
      applyLayer();
    } catch (e) {
      status.textContent = 'Map data unavailable';
      console.error('globe', e);
    }
  }
  // finer land as the globe zooms in (fetched once each, when first needed: 50m ≈ 230 KB, 10m ≈ 0.9 MB)
  const lodAsked = {};
  function needLOD(name) {
    if (lodAsked[name] || !GLOBE) return;
    lodAsked[name] = true;
    fetch(ATLAS + `countries-${name}.json`).then((r) => { if (!r.ok) throw new Error(r.status); return r.json(); }).then(async (topo) => {
      const o = topo.objects.countries, feats = [];
      let t = performance.now();
      for (const g of o.geometries) {        // one country at a time, yielding every ~10 ms
        const f = topojson.feature(topo, g);
        if (f.properties.name === 'Antarctica') continue;
        f.key = f.id || NAME_KEY[f.properties.name] || f.properties.name;
        feats.push(f);
        if (performance.now() - t > 10) { await new Promise((r) => setTimeout(r, 0)); t = performance.now(); }
      }
      const mesh = topojson.mesh(topo, o, (a, b) => a !== b);
      await GLOBE.setLOD(name, feats, mesh);
    }).catch((e) => console.warn('globe detail', name, e));
  }
  // place names (Natural Earth, public domain; ENEXT research/world/places.py)
  let placesAsked = false;
  function needPlaces() {
    if (placesAsked || !GLOBE) return;
    placesAsked = true;
    fetch('data/world/places.json?v=1').then((r) => r.json()).then((j) => GLOBE.setPlaces(j.places))
      .catch((e) => console.warn('globe places', e));
  }
  // zoom buttons and the scale bar
  function buildZoom() {
    const box = $('#zoombox');
    if (!box) return;
    box.addEventListener('click', (e) => {
      const b = e.target.closest('[data-z]');
      if (!b || !GLOBE) return;
      if (b.dataset.z === 'in') GLOBE.zoomBy(2);
      else if (b.dataset.z === 'out') GLOBE.zoomBy(0.5);
      else GLOBE.home();
    });
  }
  const NICE_KM = [0.2, 0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000];
  let viewKey = '';
  function globeView(z, kmpp, zTo, zMax) {
    const km = NICE_KM.filter((n) => n <= kmpp * 110).pop() || NICE_KM[0];
    const w = Math.round(km / kmpp);
    const key = `${z > 1.4 ? km + '|' + w : '-'}|${zTo >= zMax - 0.01}|${zTo <= 1.0001}`;
    if (key === viewKey) return;
    viewKey = key;
    const hero = $('#globe');
    if (hero) hero.classList.toggle('zoomed', z > 1.4);       // zoomed in, the copy steps back to give the map room
    const sc = $('#zscale');
    if (sc) {
      sc.classList.toggle('on', z > 1.4);
      sc.querySelector('i').style.width = w + 'px';
      sc.querySelector('span').textContent = km >= 1 ? `${km.toLocaleString('en-GB')} km` : `${km * 1000} m`;
    }
    const zin = $('#zoombox [data-z="in"]'), zout = $('#zoombox [data-z="out"]'), zh = $('#zoombox [data-z="home"]');
    if (zin) zin.disabled = zTo >= zMax - 0.01;
    if (zout) zout.disabled = zTo <= 1.0001;
    if (zh) zh.disabled = zTo <= 1.0001;
  }
  // where the page's own buttons and copy sit over the globe: no map label goes there
  const UI_OVER = '.hero-kicker, .hero-title, .hero-regime, #caseFeed, #layers, #legend, #toggles, #zoombox';
  function globeUiBoxes() {
    const c = $('#globeCanvas').getBoundingClientRect(), out = [];
    for (const el of document.querySelectorAll(UI_OVER)) {
      const r = el.getBoundingClientRect();
      if (r.width < 1 || r.height < 1 || getComputedStyle(el).opacity === '0') continue;
      out.push([r.left - c.left, r.top - c.top, r.right - c.left, r.bottom - c.top]);
    }
    return out;
  }
  // the wheel over an untouched globe scrolls the page; say once in a while how to zoom instead
  let hintAt = 0;
  function globeHint() {
    const el = $('#zhint');
    if (!el || Date.now() - hintAt < 8000) return;
    hintAt = Date.now();
    el.textContent = `Click the globe to zoom with the wheel · or hold ${MAC ? '⌘' : 'Ctrl'} and scroll`;
    el.classList.add('on');
    clearTimeout(el._t);
    el._t = setTimeout(() => el.classList.remove('on'), 2400);
  }
  function docForFeature(f) {
    if (!f) return null;
    const byNum = S.docsByNum && S.docsByNum.get(String(f.id || ''));
    if (byNum) return byNum;
    const k = NAME_KEY[f.properties && f.properties.name];
    return k ? S.docs.get(k) : null;
  }
  function applyLayer() {
    if (!GLOBE) return;
    const L = LAYERS[LAYER];
    GLOBE.setFill((f) => { const d = docForFeature(f); return d ? layerColor(L, L.get(d)) : null; });
    renderLegend();
    $$('.layer-btn').forEach((b) => b.setAttribute('aria-pressed', b.dataset.k === LAYER ? 'true' : 'false'));
  }
  function buildLayerButtons() {
    const box = $('#layers');
    for (const [k, L] of Object.entries(LAYERS)) {
      const b = document.createElement('button');
      b.type = 'button'; b.className = 'layer-btn'; b.dataset.k = k; b.textContent = L.label;
      b.addEventListener('click', () => { LAYER = k; applyLayer(); if (CT.open) renderCountryTable(); });
      box.appendChild(b);
    }
  }
  function buildToggles() {
    const box = $('#toggles');
    // [key, name, what it is]; the first four are the sky's (assets/sky.js), the rest the globe's own. What a reader turns off stays off
    const T = [['clouds', 'Clouds', 'What weather satellites see, every three hours. Contains modified EUMETSAT data, through Live Cloud Maps'], ['rain', 'Rain', 'Measured by NASA’s rain satellites about five hours ago; snow is pale violet'], ['wind', 'Wind', 'Ten metres up, from NOAA’s model for this hour; amber from gale, red from storm'],
      ['heat', 'Heat', 'Every hot spot two NASA satellites saw in the last 24 hours: fires, flares, smelters, volcanoes'], ['quakes', 'Earthquakes', 'Magnitude 4.5 and up, the last seven days (USGS)'], ['hazards', 'Disasters', 'Orange and red alerts (GDACS)'], ['assets', 'Companies', 'Plants, fields, mines and rigs of Oslo-listed companies'], ['wells', 'Wells', 'Exploration wells being drilled on the Norwegian shelf (Sodir)'],
      ['farms', 'Salmon farms', ''], ['ships', 'Ships', 'Cargo ships and tankers in Norwegian waters (Kystverket)'], ['fleet', 'Fleets', 'Every ship of nine shipping companies on Oslo Børs at its last port, up to four days old. Powered by Global Fishing Watch'], ['planes', 'Aircraft', ''], ['lanes', 'Sea lanes', ''], ['choke', 'Chokepoints', ''], ['beacons', 'Markets', ''], ['hot', 'Hotspots', 'Where the news is violent (GDELT)'], ['night', 'Night', '']];
    let off = []; try { off = JSON.parse(localStorage.getItem('world.off') || '[]'); } catch (e) { /* a private window starts with everything on */ }
    for (const [k, lab, what] of T) {
      const b = document.createElement('button'), mine = SKY && k in SKY.on, set = (on) => { if (mine) { SKY.on[k] = on; if (GLOBE) GLOBE.redraw(); } else if (GLOBE) GLOBE.setOverlay(k, on); };
      b.type = 'button'; b.className = 'tg'; b.dataset.k = k; b.textContent = lab; if (what) b.title = what; if (!SKY && ['clouds', 'rain', 'wind', 'heat'].includes(k)) continue;
      const start = !off.includes(k); b.setAttribute('aria-pressed', start ? 'true' : 'false'); if (!start) set(false);
      b.addEventListener('click', () => {
        const on = b.getAttribute('aria-pressed') !== 'true'; b.setAttribute('aria-pressed', on ? 'true' : 'false'); set(on);
        off = on ? off.filter((x) => x !== k) : off.concat(k); try { localStorage.setItem('world.off', JSON.stringify(off)); } catch (e) { /* not kept */ }
      });
      box.appendChild(b);
    }
    addNorwayButton();
  }

  // a sky layer whose picture didn't come says so instead of pretending
  function skyToggles() { for (const b of document.querySelectorAll('#toggles .tg')) if (SKY && b.dataset.k in SKY.on) b.classList.toggle('gone', performance.now() > 15000 && !SKY.ok[b.dataset.k]); }

  function addNorwayButton() {
    const box = $('#toggles');
    if (!box || box.querySelector('.tg-no')) return;
    const b = document.createElement('button');
    b.type = 'button'; b.className = 'tg tg-no'; b.textContent = '◎ Norway';
    b.title = 'Turn the globe to Norway: company sites, ships along the coast and the airlines';
    b.addEventListener('click', () => { if (GLOBE) GLOBE.focus([14, 65], 6); });
    box.insertBefore(b, box.firstChild);
  }
  function renderLegend() {
    { const el = $('#legend'); if (el) el.style.display = LAYER === 'plain' ? 'none' : ''; if (LAYER === 'plain') return; }
    const L = LAYERS[LAYER], el = $('#legend');
    let n = 0;
    for (const d of S.docs.values()) if (isNum(L.get(d))) n++;
    el.innerHTML = `<div class="lg-t"><span>${esc(L.title)}</span><i>${esc(L.sub)}</i></div><canvas width="240" height="8"></canvas>
      <div class="lg-ticks">${L.ticks.map((t) => `<span>${esc(t[1])}</span>`).join('')}</div>
      <div class="lg-nd"><span>no data</span><span class="k-choke">chokepoint</span><span class="k-beacon">market</span><span class="k-hz">disaster</span><span class="k-co">company</span><span class="k-fm">salmon farm</span><span class="k-sh">ship</span><span class="k-pl">aircraft</span><span style="margin-left:auto">${n} countries</span></div>`;
    const c = el.querySelector('canvas'), g = c.getContext('2d');
    for (let i = 0; i < 240; i++) {
      const t = i / 239;
      let v;
      if (L.kind === 'log') v = Math.exp(t * Math.log(L.domain[1]));
      else v = L.domain[0] + t * (L.domain[1] - L.domain[0]);
      g.fillStyle = layerColor(L, v) || BASE_LAND; g.fillRect(i, 0, 1, 8);
    }
  }

  /* hover card + click → drawer */
  function globeHover(h, x, y) {
    const fly = $('#flyout');
    if (GLOBE && GLOBE.showWay) GLOBE.showWay(h && h.kind === 'fleet' ? h.item : null);
    if (!h) { fly.style.display = 'none'; return; }
    let html = '';
    if (h.kind === 'country') {
      const d = docForFeature(h.item);
      html = countryCard(d, h.item.properties.name);
      const wd = SKY && SKY.on.wind && h.ll ? SKY.windAt(h.ll[0], h.ll[1]) : null; if (wd) html += fr('Wind here', `${fmt(wd.ms, 0)} m/s from the ${wd.from}`);
    } else if (h.kind === 'heat') {
      const q = h.item, a = (S.assets || []).find((x) => Math.abs(x.lat - q.lat) < .2 && Math.abs(x.lon - q.lon) < .2 / Math.max(.2, Math.cos(q.lat * Math.PI / 180)));
      html = `<div class="fn">Heat seen from space</div><div class="fr">${a ? esc(a.name) + ' · ' + esc(a.company) : 'the last 24 hours'}</div>${fr('Strength', q.mw >= 1000 ? fmt(q.mw / 1000, 1) + ' GW' : fmt(q.mw, 0) + ' MW')}<div class="hint">A fire, a flare, a smelter or a volcano · NASA FIRMS</div>`;
    } else if (h.kind === 'quake') {
      const q = h.item; html = `<div class="fn">Magnitude ${fmt(q.mag, 1)}</div><div class="fr">Earthquake · ${esc(new Date(q.at).toLocaleString('en-GB', { timeZone: 'Europe/Oslo', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }))}</div>${fr('Where', esc(q.place || '—'))}${fr('Depth', isNum(+q.depth_km) ? fmt(+q.depth_km, 0) + ' km' : '—')}<div class="hint">USGS</div>`;
    } else if (h.kind === 'well') {
      const w = h.item; html = `<div class="fn">${esc(w.prospect || w.well)}</div><div class="fr">Exploration well ${esc(w.well)} · day ${Math.round((Date.now() - pDate(w.entry)) / 864e5)}</div>${(w.owners || []).slice(0, 5).map((o) => fr(esc(o.name.replace(/ (ASA|AS|Energy AS)$/, '')), fmt(o.share, 0) + ' %')).join('')}<div class="hint">${esc(w.operator)} is drilling · Sodir</div>`;
    } else if (h.kind === 'choke') {
      const c = h.item;
      html = `<div class="fn">${esc(c.name)}</div><div class="fr">Chokepoint · ${esc(c.status)}</div>
        ${fr('Transits (7d avg)', isNum(c.avg7) ? fmt(c.avg7, 0) + '/day' : '—')}
        ${fr('vs same week last year', pctTxt(c.vs_ly), c.status === 'disrupted')}
        ${fr('vs 2023', pctTxt(c.vs_ref))}${fr('vs prior 90 days', pctTxt(c.vs_base))}
        ${fr('Tankers y/y', pctTxt(c.tanker_vs_ly))}${fr('Container y/y', pctTxt(c.container_vs_ly))}
        <div class="hint">Week to ${esc(dShort(pDate(c.latest_date)))} · IMF PortWatch</div>`;
    } else if (h.kind === 'beacon') {
      const b = h.item;
      html = `<div class="fn">${esc(b.city)}</div><div class="fr">${esc(b.name)} · ${b.open ? 'open' : 'closed'} · ${esc(b.local)}</div>
        ${fr('Last', esc(b.last))}${fr('Day', `<span class="${cls(b.chg)}">${esc(b.chgTxt)}</span>`, true)}
        ${fr('σ-move', isNum(b.z) ? sgn(b.z, 1, 'σ') : '—')}${fr('1 month', esc(b.m1))}${fr('YTD', esc(b.ytd))}`;
    } else if (h.kind === 'hazard') {
      const z = h.item;
      html = `<div class="fn">${esc(z.name || 'Hazard')}</div><div class="fr">GDACS · ${esc(z.alert_level)} alert</div>
        <div style="color:var(--text2);max-width:260px;white-space:normal">${esc(/^magnitude 0\b/i.test(z.severity || '') ? '' : (z.severity || ''))}</div>
        <div class="hint">${esc(z.country || '')}${z.from_date ? ' · since ' + esc(dShort(pDate(z.from_date))) : ''}</div>`;
    } else if (h.kind === 'asset') {
      const a = h.item;
      html = `<div class="fn">${esc(a.name)}</div><div class="fr">${esc(a.company)} · ${esc(a.kind)}</div>
        <div style="color:var(--text2);max-width:260px;white-space:normal">${esc(a.detail || '')}</div>
        ${a.alert ? fr(`${HZ_KIND[a.alert.eventtype] || 'Disaster'} ${fmt(+a.alert.km, 0)} km away`, esc(a.alert.alert_level), true) : ''}
        <div class="hint">${esc(a.ticker)} · ${COARSE ? 'tap again' : 'click'} for the company watch</div>`;
    } else if (h.kind === 'farm') {
      const f = h.item, x = f.ids || {};
      html = `<div class="fn">${esc(f.name)}</div><div class="fr">${esc(f.company)} · salmon farm</div>
        ${isNum(+x.mtb_t) && x.mtb_t != null ? fr('Allowed biomass (MTB)', fmt(+x.mtb_t, 0) + ' t') : ''}${x.prod_area ? fr('Production area', esc(x.prod_area)) : ''}
        <div class="hint">Fiskeridirektoratet site ${esc(x.site_nr || '')} · ${COARSE ? 'tap again' : 'click'} for ${esc(f.ticker)}'s dossier</div>`;
    } else if (h.kind === 'ship') {
      const v = h.item;
      html = `<div class="fn">${esc(v.name || 'MMSI ' + v.mmsi)}</div><div class="fr">${esc(v.ship_class)} · ${isNum(+v.sog) ? fmt(+v.sog, 1) + ' kn' : '—'}</div>
        ${v.destination ? fr('Destination (AIS)', esc(v.destination)) : ''}
        <div class="hint">Kystverket AIS · seen ${esc(new Date(v.at).toLocaleTimeString('en-GB', { timeZone: 'Europe/Oslo', hour: '2-digit', minute: '2-digit' }))}</div>`;
    } else if (h.kind === 'fleet') {
      const f = h.item, dd = (t) => dShort(pDate(String(t).slice(0, 10)));
      html = `<div class="fn">${esc(f.ship)}</div><div class="fr">${esc(f.company)} · ${FLEET_KIND[f.kind]}</div>
        <div style="color:var(--text2);max-width:270px;white-space:normal">${f.here ? `In ${esc(f.port)} since ${esc(dd(f.a))}.` : `Left ${esc(f.port)} on ${esc(dd(f.b))}. Where it is now isn’t in the open data.`}${f.way && f.way.length > 1 ? ` Before that: ${esc(f.way.slice(0, -1).reverse().map((w) => w[3]).filter((x, i, a) => x && x !== a[i - 1]).join(', '))}.` : ''}</div>
        <div class="hint">Seen by satellite up to ${esc(dd(f.upto))} · ${COARSE ? 'tap again' : 'click'} for ${esc(f.ticker)}</div>`;
    } else if (h.kind === 'plane') {
      const p = h.item;
      html = `<div class="fn">${esc(p.callsign || p.reg)}</div><div class="fr">${esc(p.operator)} · ${esc(p.reg)} · ${esc(p.type)}</div>
        ${fr('Altitude', isNum(+p.alt_ft) && p.alt_ft != null ? fmt(+p.alt_ft, 0) + ' ft' : 'ground')}${fr('Speed', isNum(+p.gs_kt) && p.gs_kt != null ? fmt(+p.gs_kt, 0) + ' kt' : '—')}
        <div class="hint">adsb.lol · ${esc(p.ticker)} · updated every 15 min</div>`;
    }
    fly.innerHTML = html;
    fly.style.display = 'block';
    const hero = $('#globe');
    const w = fly.offsetWidth, hh = fly.offsetHeight;
    let left = x + 18, top = y - hh / 2;
    if (left + w > hero.clientWidth - 8) left = x - w - 18;
    top = clamp(top, 8, hero.clientHeight - hh - 8);
    fly.style.left = left + 'px'; fly.style.top = top + 'px';
  }
  const pctTxt = (v) => (isNum(v) ? sgn(v * 100, 0, '%') : '—');
  const fr = (k, v, hl) => `<div class="row${hl ? ' hl' : ''}"><span>${esc(k)}</span><b>${v}</b></div>`;
  function countryCard(d, fallbackName) {
    if (!d) return `<div class="fn">${esc(fallbackName || '—')}</div><div class="fr">No data</div>`;
    const t = d.tension, p = d.policy, m = d.macro || {};
    const L = LAYERS[LAYER];
    const hl = (k) => LAYER === k;
    let s = `<div class="fn">${esc(d.name)}</div><div class="fr">${esc([d.region, d.sub].filter(Boolean).join(' · '))}</div>`;
    s += fr('Tension', t ? `${fmt(t.tension, 0)}/100${isNum(t.spike) ? ' · ' + fmt(t.spike, 1) + '×' : ''}` : '—', hl('tension'));
    if (p) s += fr('Policy rate', `${fmt(p.rate, 2)}%${isNum(p.step_bp) ? ` <span class="${cls(p.step_bp)}">${sgn(p.step_bp, 0, 'bp')}</span>` : ''}`, hl('policy'));
    if (isNum(d.real_rate)) s += fr('Real rate', sgn(d.real_rate, 2, ' pp'), hl('real'));
    if (d.y10) s += fr('10Y yield', fmt(d.y10.v, 2) + '%');
    const inf = m.inflation && m.inflation[YEAR], gdp = m.gdp_growth && m.gdp_growth[YEAR];
    if (isNum(inf)) s += fr(`Inflation ${YEAR}e`, fmt(inf, 1) + '%', hl('inflation'));
    if (isNum(gdp)) s += fr(`GDP growth ${YEAR}e`, sgn(gdp, 1, '%'), hl('growth'));
    if (d.fx && isNum(d.fx.strength_1m)) s += fr(`${d.ccy} vs USD 1M`, `<span class="${cls(d.fx.strength_1m)}">${sgn(d.fx.strength_1m, 2, '%')}</span>`, hl('fx'));
    if (d.equity) s += fr(`${d.equity.name} 1M`, `<span class="${cls(d.equity.chg_1m)}">${sgn(d.equity.chg_1m, 2, '%')}</span>`, hl('equity'));
    if (d.sanctions) s += fr('OFAC entries', fmt(d.sanctions.listed, 0) + (d.sanctions.new_90d ? ` · +${d.sanctions.new_90d} 90d` : ''), hl('sanctions'));
    if (d.hazards && d.hazards.length) s += fr('Disaster alerts', `${d.hazards.length} active`);
    s += `<div class="hint">${COARSE ? 'Tap again' : 'Click'} for the country dossier</div>`;
    return s;
  }
  let lastTapKey = null;
  function globeClick(h) {
    if (h.kind === 'country') {
      const d = docForFeature(h.item);
      if (COARSE && lastTapKey !== h.item.key) { lastTapKey = h.item.key; return; }
      if (d) openDrawer(d);
    } else if (h.kind === 'choke') {
      location.hash = '#shipping';
    } else if (h.kind === 'hazard' && h.item.url) {
      window.open(h.item.url, '_blank', 'noopener');
    } else if (h.kind === 'asset') {
      if (COARSE && lastTapKey !== h.item.asset_id) { lastTapKey = h.item.asset_id; return; }
      document.getElementById('companies').scrollIntoView({ behavior: REDUCE ? 'auto' : 'smooth' });
      flashAsset(h.item.asset_id);
    } else if (h.kind === 'fleet') {
      if (COARSE && lastTapKey !== 'fleet' + h.item.id) { lastTapKey = 'fleet' + h.item.id; return; }
      location.href = 'dossier.html?isin=' + h.item.isin;
    } else if (h.kind === 'farm') {
      if (COARSE && lastTapKey !== h.item.asset_id) { lastTapKey = h.item.asset_id; return; }
      if (DOSSIER[h.item.ticker]) location.href = 'dossier.html?isin=' + DOSSIER[h.item.ticker] + '#secPhys';
    }
  }

  /* ═══ COUNTRY DRAWER ═════════════════════════════════════════════════════ */
  function kv(k, v) { return `<div class="kv"><span>${esc(k)}</span><b>${v}</b></div>`; }
  function openDrawer(d) {
    const m = d.macro || {};
    const yv = (k, y) => (m[k] && isNum(m[k][y]) ? m[k][y] : null);
    let s = `<div class="dr-name">${esc(d.name)}</div><div class="dr-reg">${esc([d.region, d.sub, d.ccy].filter(Boolean).join(' · '))}</div>`;
    const t = d.tension;
    if (t) {
      const hs = S.hot.find((h) => h.iso2 === d.iso2);
      s += `<div class="dr-sec"><h4>Geopolitics · GDELT</h4>${kv('Tension (7d)', fmt(t.tension, 0) + '/100')}
        ${kv('Spike vs 60-day norm', isNum(t.spike) ? fmt(t.spike, 2) + '×' : '—')}
        ${kv('Violence articles, 7d', fmt(isNum(t.violence_7d) ? t.violence_7d : t.conflict_7d, 0) + ' of ' + fmt(t.articles_7d, 0))}
        ${t.rank ? kv('Hotspot rank', '#' + t.rank) : ''}`;
      if (hs && hs.spark) s += `<div style="margin-top:8px">${spark(hs.spark, { w: 390, h: 44, color: 'var(--dn)', dirColor: false })}</div>`;
      if (hs && hs.top_dyads && hs.top_dyads.length) {
        s += `<div class="note" style="margin-top:6px">Most-reported: ${hs.top_dyads.filter((x) => x.a1 && x.a2).slice(0, 3).map((x) =>
          esc(title(x.a1) + (x.a2 ? ' → ' + title(x.a2) : '') + ' (' + x.label.toLowerCase() + ')')).join(' · ')}</div>`;
      }
      if (hs && hs.top_sources && hs.top_sources.length) {
        s += `<div class="note">${hs.top_sources.slice(0, 3).map((x) =>
          `<a href="${esc(safeUrl(x.url))}" target="_blank" rel="noopener nofollow">${esc(x.domain)}</a>${x.title ? ' — ' + esc(x.title) : ''}`).join('<br>')}</div>`;
      }
      s += `</div>`;
    }
    if (d.policy || d.y10 || isNum(d.real_rate)) {
      const p = d.policy || {};
      s += `<div class="dr-sec"><h4>Rates</h4>`;
      if (d.policy) {
        s += kv(p.bank || 'Policy rate', p.range ? `${fmt(p.range[0], 2)}–${fmt(p.range[1], 2)}%` : fmt(p.rate, 2) + '%');
        if (p.step_date) s += kv('Last move', `<span class="${cls(p.step_bp)}">${sgn(p.step_bp, 0, ' bp')}</span> · ${esc(dLong(pDate(p.step_date)))}`);
        if (isNum(p.net_bp_12m)) s += kv('12 months', `${p.hikes_12m || 0} hike(s), ${p.cuts_12m || 0} cut(s) · ${sgn(p.net_bp_12m, 0, ' bp')}`);
      }
      if (isNum(d.real_rate)) s += kv(`Real rate (vs ${YEAR} inflation)`, sgn(d.real_rate, 2, ' pp'));
      if (d.y10) s += kv('10-year yield', `${fmt(d.y10.v, 2)}% <span class="${cls(d.y10.chg_1m)}">${sgn(d.y10.chg_1m, 0, 'bp')} 1M</span>`);
      s += `</div>`;
    }
    if (d.equity || d.fx) {
      s += `<div class="dr-sec"><h4>Markets</h4>`;
      if (d.equity) s += kv(d.equity.name, `${fmt(d.equity.last, 0)} · <span class="${cls(d.equity.chg_1d)}">${sgn(d.equity.chg_1d, 2, '%')}</span> 1D · <span class="${cls(d.equity.chg_ytd)}">${sgn(d.equity.chg_ytd, 1, '%')}</span> YTD`);
      if (d.fx) s += kv(`${d.ccy} vs USD`, `<span class="${cls(d.fx.strength_1m)}">${sgn(d.fx.strength_1m, 2, '%')}</span> 1M · <span class="${cls(d.fx.strength_ytd)}">${sgn(d.fx.strength_ytd, 1, '%')}</span> YTD`);
      s += `</div>`;
    }
    if (Object.keys(m).length) {
      s += `<div class="dr-sec"><h4>Macro · IMF WEO</h4><div class="kv"><span></span><b style="color:var(--text3)">${YEAR - 1} · ${YEAR}e · ${YEAR + 1}f</b></div>`;
      const rowM = (lab, k, dp, suf, signed) => {
        const vals = [YEAR - 1, YEAR, YEAR + 1].map((y) => yv(k, y));
        if (vals.every((v) => v == null)) return '';
        return kv(lab, vals.map((v) => (v == null ? '—' : signed ? sgn(v, dp, suf) : fmt(v, dp) + suf)).join(' · '));
      };
      s += rowM('Real GDP growth', 'gdp_growth', 1, '%', true) + rowM('Inflation', 'inflation', 1, '%') +
        rowM('Unemployment', 'unemployment', 1, '%') + rowM('Current account, % GDP', 'current_account', 1, '%', true) +
        rowM('Gov. balance, % GDP', 'gov_balance', 1, '%', true) + rowM('Gov. gross debt, % GDP', 'gov_debt', 0, '%') +
        rowM('GDP, USD bn', 'gdp_usd_bn', 0, '');
      s += `</div>`;
    }
    if (d.sanctions) {
      s += `<div class="dr-sec"><h4>Sanctions · OFAC SDN</h4>${kv('Active linked entries', fmt(d.sanctions.listed, 0))}
        ${kv('New, 90 days', fmt(d.sanctions.new_90d, 0))}${kv('New, 12 months', fmt(d.sanctions.new_365d, 0))}</div>`;
    }
    if (d.hazards && d.hazards.length) {
      s += `<div class="dr-sec"><h4>Disaster alerts · GDACS</h4>${d.hazards.map((z) =>
        kv(`${z.level} · ${z.type}`, esc(z.name || ''))).join('')}</div>`;
    }
    $('#drawerBody').innerHTML = s;
    $('#drawer').classList.add('open'); $('#scrim').classList.add('open');
    $('#drawer').setAttribute('aria-hidden', 'false');
    $('#drawerX').focus();
    const f = FEATS.find((x) => docForFeature(x) === d);
    if (f && GLOBE) GLOBE.focus(f.c, 1.5);
  }
  function closeDrawer() {
    $('#drawer').classList.remove('open'); $('#scrim').classList.remove('open');
    $('#drawer').setAttribute('aria-hidden', 'true');
  }
  const title = (s) => String(s || '').toLowerCase().replace(/\b[a-z]/g, (c) => c.toUpperCase());
  // mirrors the brief's rule (ENEXT analytics/brief.py GENERIC_ACTORS): "Community (fight)" says nothing
  const GENERIC = new Set(['COMMUNITY', 'EMPLOYEE', 'POLICE', 'PRISON', 'SCHOOL', 'STUDENT', 'TEACHER', 'PROTESTER',
    'MILITANT', 'ARMY', 'FIGHTER', 'SOLDIER', 'GOVERNMENT', 'AUTHORITIES', 'CITIZEN', 'RESIDENT', 'HOSPITAL', 'MEDIA',
    'COMPANY', 'BUSINESS', 'WORKER', 'CRIMINAL', 'SUSPECT', 'GUNMAN', 'PRESIDENT', 'MINISTER', 'OFFICIAL', 'JUDGE',
    'COURT', 'LAWMAKER', 'PARLIAMENT', 'UNIVERSITY', 'PARTY', 'OPPOSITION', 'REBEL', 'MIGRANT', 'REFUGEE', 'CHILD',
    'WOMAN', 'MEN', 'FAMILY', 'VILLAGE', 'TOWN', 'CITY', 'MILITARY', 'SECURITY FORCES', 'PRIME MINISTER', 'COMMANDER',
    'HEALTH MINIST', 'MEMBER NATION', 'THE UN', 'ATTACKER', 'KILLER', 'INMATE', 'DOCTOR']);
  const goodDyad = (list) => (list || []).find((x) => {
    const a1 = String(x.a1 || '').toUpperCase(), a2 = String(x.a2 || '').toUpperCase();
    return a1 && a2 && a1 !== a2 && !(GENERIC.has(a1) && GENERIC.has(a2));
  }) || null;
  const safeUrl = (u) => (/^https?:\/\//i.test(u || '') ? u : '#');

  /* ═══ COUNTRY TABLE VIEW (the globe's accessible twin) ═══════════════════ */
  const CT = { open: false, sort: null, dir: -1 };
  const CT_COLS = [
    ['name', 'Country', (d) => d.name, (v) => esc(v)],
    ['tension', 'Tension', (d) => d.tension && d.tension.tension, (v) => fmt(v, 0)],
    ['spike', 'Spike', (d) => d.tension && d.tension.spike, (v) => (isNum(v) ? fmt(v, 1) + '×' : '—')],
    ['policy', 'Policy', (d) => d.policy && d.policy.rate, (v) => (isNum(v) ? fmt(v, 2) + '%' : '—')],
    ['real', 'Real', (d) => d.real_rate, (v) => sgn(v, 1)],
    ['infl', 'Infl. ' + YEAR, (d) => d.macro && d.macro.inflation && d.macro.inflation[YEAR], (v) => (isNum(v) ? fmt(v, 1) + '%' : '—')],
    ['gdp', 'GDP ' + YEAR, (d) => d.macro && d.macro.gdp_growth && d.macro.gdp_growth[YEAR], (v) => sgn(v, 1, '%')],
    ['fx', 'FX 1M', (d) => d.fx && d.fx.strength_1m, (v) => sgn(v, 2, '%')],
    ['eq', 'Equity 1M', (d) => d.equity && d.equity.chg_1m, (v) => sgn(v, 2, '%')],
    ['sanc', 'OFAC', (d) => d.sanctions && d.sanctions.listed, (v) => fmt(v, 0)],
  ];
  function renderCountryTable() {
    const el = $('#ctable');
    const key = CT.sort || ({ tension: 'tension', policy: 'policy', real: 'real', inflation: 'infl', growth: 'gdp', fx: 'fx', equity: 'eq', sanctions: 'sanc' })[LAYER];
    const col = CT_COLS.find((c) => c[0] === key) || CT_COLS[1];
    const rows = Array.from(S.docs.values()).filter((d) => d.iso2 !== 'XM' && CT_COLS.slice(1).some((c) => isNum(c[2](d))));
    rows.sort((a, b) => {
      const va = col[2](a), vb = col[2](b);
      if (col[0] === 'name') return CT.dir * String(va).localeCompare(String(vb)) * -1;
      return (isNum(vb) ? vb : -Infinity) * -CT.dir - (isNum(va) ? va : -Infinity) * -CT.dir;
    });
    el.innerHTML = `<table class="intel-table"><thead><tr>${CT_COLS.map((c) =>
      `<th class="${c[0] === 'name' ? '' : 'r'}" data-k="${c[0]}">${esc(c[1])}${c[0] === col[0] ? (CT.dir < 0 ? ' ▾' : ' ▴') : ''}</th>`).join('')}</tr></thead>
      <tbody>${rows.map((d) => `<tr data-iso="${esc(d.iso2)}" style="cursor:pointer">${CT_COLS.map((c) =>
        `<td class="${c[0] === 'name' ? '' : 'r'}">${c[3](c[2](d))}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
    el.querySelectorAll('th').forEach((th) => th.addEventListener('click', () => {
      CT.dir = CT.sort === th.dataset.k ? -CT.dir : -1; CT.sort = th.dataset.k; renderCountryTable();
    }));
    el.querySelectorAll('tbody tr').forEach((tr) => tr.addEventListener('click', () => {
      const d = S.docs.get(tr.dataset.iso); if (d) openDrawer(d);
    }));
  }

  /* ═══ SECTIONS ═══════════════════════════════════════════════════════════ */

  /* ── ticker tape ── */
  const TAPE = ['eq.spx', 'eq.ixic', 'eq.sx5e', 'eq.dax', 'eq.ftse', 'eq.osebx', 'eq.n225', 'eq.hsi', 'eq.shcomp',
    'eq.nifty', 'fx.dxy', 'fx.eurusd', 'fx.usdjpy', 'fx.usdnok', 'fx.eurnok', 'yc.us.2y', 'yc.us.10y', 'yc.de.10y',
    'yc.jp.10y', 'yc.no.10y', 'cmd.brent', 'cmd.ttf', 'cmd.gold', 'cmd.copper', 'vol.vix', 'cr.us_hy_oas', 'cx.btc',
    'cx.eth', 'nor.salmon'];
  function renderTape() {
    const items = TAPE.map(B).filter(Boolean);
    if (!items.length) return;
    const html = items.map((r) => `<span class="tape-item"><span class="tk">${esc(r.short)}</span><span class="v">${esc(lvl(r))}</span><span class="c ${cls(r.chg_1d)}">${esc(chg(r, r.chg_1d))}</span></span>`).join('');
    const track = $('#tapeTrack');
    track.innerHTML = html + (REDUCE ? '' : html);
    if (!REDUCE) {
      requestAnimationFrame(() => {
        const w = track.scrollWidth / 2;
        track.style.setProperty('--tape-dur', Math.round(w / 38) + 's');
        track.classList.add('run');
      });
    }
  }

  /* ── header pills + regime chip ── */
  function renderHeader() {
    const h = S.health;
    const now = Date.now();
    let ok = 0, warn = 0, bad = 0;
    for (const x of h) {
      const st = healthState(x, now);
      if (st === 'ok') ok++; else if (st === 'warn') warn++; else bad++;
    }
    const pill = $('#pillHealth');
    const last = S.lastRun ? S.lastRun.finished_at || S.lastRun.started_at : null;
    // the scheduler's own heartbeat outranks per-source states: a stalled pipeline can't be "healthy"
    const pipe = INTEL.pipelineHealth(last, now);
    pill.className = 'meta-pill ' + (pipe.state === 'bad' || bad ? 'bad' : pipe.state === 'warn' || warn ? 'warn' : 'ok');
    $('#pillHealthT').innerHTML = pipe.state === 'bad'
      ? `<b>Pipeline stalled</b> · last run ${ago(last)}`
      : h.length ? `<b>${ok}/${h.length}</b> sources healthy` : 'No health data';
    $('#pillAsof').textContent = last ? 'Updated ' + ago(last) : '—';
    $('#railAsof').textContent = last ? 'pipeline ' + ago(last) : '';
    const rg = S.regimeNow;
    if (rg) {
      const c = regimeColor(rg.label);
      $('#heroRegimeVal').textContent = rg.label;
      $('#heroRegimeVal').style.color = c;
      $('#heroRegimeSc').textContent = sgn(rg.score, 2);
    }
  }
  const regimeColor = (l) => (l === 'RISK-ON' ? 'var(--green)' : l === 'RISK-OFF' || l === 'STRESS' ? 'var(--red)' : 'var(--text2)');

  /* ── brief ── */
  const CATS = { pattern: ['✦', 'Pattern'], markets: ['◆', 'Markets'], rates: ['∿', 'Rates'], fx: ['⇄', 'FX'],
    commodities: ['◈', 'Commodities'], credit: ['▤', 'Credit'], macro: ['≡', 'Macro'], policy: ['▣', 'Central banks'],
    regime: ['◐', 'Regime'], geopolitics: ['⊕', 'Geopolitics'], shipping: ['◎', 'Shipping'], sanctions: ['⊘', 'Sanctions'],
    hazards: ['⚠︎', 'Hazards'], norway: ['◇', 'Norway'] };
  const sevColor = (s) => (s >= 70 ? 'var(--red)' : s >= 50 ? 'var(--amber)' : 'var(--ice)');
  function renderBrief(day) {
    const grid = $('#briefGrid');
    const days = Array.from(new Set(S.brief.map((b) => b.brief_date)));
    const sel = $('#briefDay');
    if (sel.options.length !== days.length) {
      sel.innerHTML = days.map((d, i) => `<option value="${esc(d)}">${i === 0 ? 'Today — ' : ''}${esc(dLong(pDate(d)))}</option>`).join('');
    }
    day = day || sel.value || days[0];
    const items = S.brief.filter((b) => b.brief_date === day).sort((a, b) => a.rank - b.rank);
    if (!items.length) { grid.innerHTML = '<div class="empty" style="grid-column:1/-1">No brief items — a quiet tape.</div>'; return; }
    $('#briefAsof').textContent = `${items.length} items · generated ${ago(items[0].created_at)}`;
    grid.innerHTML = items.map((b, i) => {
      const [g, lab] = CATS[b.category] || ['◆', b.category];
      const sid = (b.series_ids || [])[0];
      const r = sid && B(sid);
      const pips = Array.from({ length: 5 }, (_, k) => `<i class="${b.severity >= (k + 1) * 18 ? 'on' : ''}"></i>`).join('');
      const asof = b.data && b.data.as_of ? dShort(pDate(b.data.as_of)) : '';
      return `<a class="bcard${i < 2 ? ' lead' : ''}" href="#${esc(b.anchor || 'brief')}" style="--sev:${sevColor(b.severity)}"
          data-iso="${esc((b.data && b.data.iso2) || '')}">
        <div class="bmeta"><span class="cat"><b>${g}</b>${esc(lab)}</span><span class="bsev" title="Severity ${b.severity}/100">${pips}</span></div>
        <div class="bh">${esc(fixMinus(b.headline))}</div>
        ${b.detail ? `<div class="bd">${esc(fixMinus(b.detail))}</div>` : ''}
        <div class="bfoot"><span class="asof">${asof ? 'as of ' + esc(asof) : ''}</span>${r && r.spark ? spark(r.spark.slice(-60), { w: i < 2 ? 150 : 96, h: 24 }) : ''}</div>
      </a>`;
    }).join('');
    grid.querySelectorAll('.bcard[data-iso]').forEach((a) => {
      if (!a.dataset.iso) return;
      a.addEventListener('click', (e) => { const d = S.docs.get(a.dataset.iso); if (d) { e.preventDefault(); openDrawer(d); } });
    });
  }

  /* ── regime ── */
  const COMP = {
    vix: ['Equity implied vol (VIX)', (v) => fmt(v, 1)], move: ['Rates implied vol (MOVE)', (v) => fmt(v, 0)],
    hy: ['US high-yield spreads', (v) => fmt(v, 2) + '%'], trend: ['S&P 500 vs 200-day avg', (v) => sgn(v * 100, 1, '%')],
    breadth: ['Global breadth (>50d MA)', (v) => fmt(v, 0) + '%'], cu_au: ['Copper/gold, 20d', (v) => sgn(v * 100, 1, '%')],
    dxy: ['Dollar (DXY), 20d', (v) => sgn(v * 100, 1, '%')], em_fx: ['EM FX vs USD, 20d', (v) => sgn(v * 100, 1, '%')],
    btc: ['Bitcoin, 20d', (v) => sgn(v * 100, 1, '%')],
  };
  function renderRegime() {
    const rg = S.regimeNow;
    if (!rg) { $('#regimeLabel').textContent = '—'; return; }
    $('#regimeLabel').textContent = rg.label;
    $('#regimeLabel').style.color = regimeColor(rg.label);
    const hist = S.regime.slice().reverse();
    const p5 = hist.length > 6 ? hist[hist.length - 6].score : null;
    $('#regimeScore').innerHTML = `score <b style="color:var(--text1)">${sgn(rg.score, 2)}</b>${isNum(p5) ? ` · <span class="${cls(rg.score - p5)}">${sgn(rg.score - p5, 2)}</span> over 5 sessions` : ''}`;
    $('#regimeAsof').textContent = 'as of ' + dLong(pDate(rg.obs_date));
    mount($('#regimeGauge'), (el) => drawGauge(el, rg.score));
    lineChart($('#regimeHist'), {
      aria: 'Risk regime score history', yFmt: (v) => sgn(v, 1),
      series: [{ key: 'score', label: 'Regime score', color: 'var(--s1)', data: hist.map((r) => [pDate(r.obs_date), r.score]), area: true }],
      bands: [{ y0: 0.45, y1: 9, color: 'rgba(67,224,151,0.06)' }, { y0: -9, y1: -0.45, color: 'rgba(240,96,96,0.06)' }],
      hLines: [{ y: 0, color: 'var(--axis)' }],
      tipFmt: (se, v) => sgn(v, 2),
    });
    const comps = rg.components || {};
    const box = $('#regimeComps');
    const keys = Object.keys(COMP).filter((k) => comps[k]);
    const maxC = d3.max(keys, (k) => Math.abs(comps[k].z * comps[k].w)) || 1;
    box.innerHTML = keys.map((k) => {
      const c = comps[k], [lab, f] = COMP[k];
      const contrib = c.z * c.w;
      const wpx = Math.abs(contrib) / maxC * 50;
      return `<div class="comp-row"><span class="cl" title="${esc(lab)}">${esc(lab)} <span class="faint">${esc(isNum(c.raw) ? f(c.raw) : '')}</span></span>
        <svg viewBox="0 0 100 10" preserveAspectRatio="none" style="width:100%;height:10px"><line x1="50" x2="50" y1="0" y2="10" stroke="var(--axis)" stroke-width="0.6"/>
        <rect x="${contrib >= 0 ? 50 : 50 - wpx}" y="2" width="${Math.max(0.8, wpx)}" height="6" rx="1" fill="${contrib >= 0 ? 'var(--up)' : 'var(--dn)'}"/></svg>
        <span class="cz ${cls(c.z)}">${sgn(c.z, 2, 'σ')}</span></div>`;
    }).join('');
  }
  function drawGauge(el, score) {
    const W = el.clientWidth, H = el.clientHeight || 170;
    const cx = W / 2, cy = H - 14, R = Math.min(W / 2 - 16, H - 30);
    const a = (v) => Math.PI + (clamp(v, -2, 2) + 2) / 4 * Math.PI;   // −2 → left, +2 → right
    const arc = (v0, v1, r0, r1) => d3.arc()({ innerRadius: r0, outerRadius: r1, startAngle: a(v0) - Math.PI * 1.5, endAngle: a(v1) - Math.PI * 1.5 });
    const t = `translate(${cx},${cy})`;
    let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="Regime gauge ${esc(fmt(score, 2))}">`;
    s += `<path transform="${t}" d="${arc(-2, -0.45, R - 12, R)}" fill="rgba(240,96,96,0.55)"/>`;
    s += `<path transform="${t}" d="${arc(-0.45, 0.45, R - 12, R)}" fill="rgba(164,173,191,0.28)"/>`;
    s += `<path transform="${t}" d="${arc(0.45, 2, R - 12, R)}" fill="rgba(67,224,151,0.55)"/>`;
    for (const v of [-2, -1, 0, 1, 2]) {
      const an = a(v), x1 = cx + Math.cos(an) * (R + 3), y1 = cy + Math.sin(an) * (R + 3), x2 = cx + Math.cos(an) * (R + 8), y2 = cy + Math.sin(an) * (R + 8);
      s += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="var(--text4)"/>`;
    }
    const an = a(score);
    s += `<line x1="${cx}" y1="${cy}" x2="${cx + Math.cos(an) * (R - 18)}" y2="${cy + Math.sin(an) * (R - 18)}" stroke="var(--text1)" stroke-width="2.4" stroke-linecap="round"/>`;
    s += `<circle cx="${cx}" cy="${cy}" r="5" fill="var(--text1)"/>`;
    s += `<text x="${cx - R}" y="${cy + 12}" fill="var(--red)" font-size="9" letter-spacing="1.5">RISK-OFF</text>`;
    s += `<text x="${cx + R}" y="${cy + 12}" fill="var(--green)" font-size="9" text-anchor="end" letter-spacing="1.5">RISK-ON</text></svg>`;
    el.innerHTML = s;
  }

  /* ── cross-asset matrix ── */
  const MX_GROUPS = [
    ['equity', 'Equities'], ['rates', 'Rates & spreads'], ['fx', 'Currencies'], ['commodity', 'Commodities & freight'],
    ['credit', 'Credit'], ['vol', 'Volatility'], ['crypto', 'Crypto'], ['macro', 'Macro & liquidity'],
  ];
  const groupOf = (r) => (r.asset_class === 'shipping' ? 'commodity' : r.asset_class === 'derived' ? 'macro' : r.asset_class);
  const MX = { filter: 'all', mode: 'sigma', sort: null, dir: -1, open: null };
  const HORIZON = { chg_1d: 1, chg_1w: 5, chg_1m: 21, chg_3m: 63, chg_ytd: null, chg_1y: 252 };
  function ytdDays() { const n = new Date(); return Math.max(1, Math.round((n - Date.UTC(n.getUTCFullYear(), 0, 1)) / 864e5 * 252 / 365)); }
  function heat(r, key) {
    const v = r[key];
    if (!isNum(v) || v === 0) return 'transparent';
    let t;
    const sd = isNum(r.z_1d) && r.z_1d !== 0 && isNum(r.chg_1d) ? Math.abs(r.chg_1d / r.z_1d) : null;
    const h = HORIZON[key] == null ? ytdDays() : HORIZON[key];
    const f = r.frequency === 'W' ? 5 : 1;
    if (MX.mode === 'sigma' && sd) t = Math.abs(v) / (2.2 * sd * Math.sqrt(Math.max(1, h / f)));
    else {
      const ref = { chg_1d: 1.5, chg_1w: 3, chg_1m: 6, chg_3m: 10, chg_ytd: 15, chg_1y: 20 }[key];
      t = Math.abs(v) / (r.chg_mode === 'bp' ? ref * 8 : ref);
    }
    t = clamp(t, 0, 1);
    const a = (0.06 + 0.5 * Math.pow(t, 0.85)).toFixed(3);
    return v > 0 ? `rgba(67,224,151,${a})` : `rgba(240,96,96,${a})`;
  }
  function renderMatrix() {
    const tb = $('#mxTable');
    let rows = S.boardList.filter((r) => (r.tags || []).includes('matrix'));
    if (MX.filter !== 'all') rows = rows.filter((r) => groupOf(r) === MX.filter);
    const cols = [['nm', 'Instrument'], ['last', 'Last'], ['chg_1d', '1D'], ['chg_1w', '1W'], ['chg_1m', '1M'], ['chg_3m', '3M'],
      ['chg_ytd', 'YTD'], ['chg_1y', '1Y'], ['z_1d', 'σ today'], ['rng', '52-week'], ['sp', '120 days']];
    let h = `<thead><tr>${cols.map((c) => `<th data-k="${c[0]}">${esc(c[1])}${MX.sort === c[0] ? (MX.dir < 0 ? ' ▾' : ' ▴') : ''}</th>`).join('')}</tr></thead><tbody>`;
    for (const [g, glab] of MX_GROUPS) {
      let grp = rows.filter((r) => groupOf(r) === g);
      if (!grp.length) continue;
      if (MX.sort && MX.sort in HORIZON || MX.sort === 'z_1d') {
        grp = grp.slice().sort((a, b) => (isNum(b[MX.sort]) ? b[MX.sort] : -1e9) * -MX.dir - (isNum(a[MX.sort]) ? a[MX.sort] : -1e9) * -MX.dir);
      }
      h += `<tr class="grp"><td colspan="${cols.length}">${esc(glab)}</td></tr>`;
      for (const r of grp) {
        const cell = (k) => `<td class="hc" style="--hc:${heat(r, k)}"><span class="${cls(r[k])}">${esc(chg(r, r[k]))}</span></td>`;
        const rng = isNum(r.pct_52w) ? `<span class="rng" title="52w low ${esc(lvl(r, r.lo_52w))} · high ${esc(lvl(r, r.hi_52w))}"><i style="left:calc(${(r.pct_52w * 100).toFixed(1)}% - 1.5px)"></i></span>` : '<span class="faint">—</span>';
        h += `<tr class="row" data-sid="${esc(r.series_id)}" tabindex="0">
          <td class="nm">${esc(r.short)}<small>${esc(r.unit && r.unit !== 'index' ? r.unit : '')}</small>${r.stale ? '<span class="stale-tag">STALE</span>' : ''}${r.meta && r.meta.roll ? `<span class="roll-tag" title="Front-month contract rolled today (next ÷ old = ${esc(fmt(r.meta.roll.ratio, 4))}); the 1D move is the new contract's own change, not the gap">↻ ROLL</span>` : ''}</td>
          <td>${esc(lvl(r))}</td>${cell('chg_1d')}${cell('chg_1w')}${cell('chg_1m')}${cell('chg_3m')}${cell('chg_ytd')}${cell('chg_1y')}
          <td class="zc ${isNum(r.z_1d) && Math.abs(r.z_1d) >= 2.5 ? (r.z_1d > 0 ? 'up' : 'dn') : 'muted'}">${isNum(r.z_1d) ? sgn(r.z_1d, 1, 'σ') : '—'}</td>
          <td>${rng}</td><td>${spark(r.spark, { w: 110, h: 22 })}</td></tr>`;
        if (MX.open === r.series_id) h += `<tr class="xp"><td colspan="${cols.length}" style="padding:10px 12px 14px;height:auto"><div class="chart" id="mxOpen" style="height:190px"></div></td></tr>`;
      }
    }
    tb.innerHTML = h + '</tbody>';
    tb.querySelectorAll('th').forEach((th) => th.addEventListener('click', () => {
      const k = th.dataset.k;
      if (!(k in HORIZON) && k !== 'z_1d') return;
      if (MX.sort === k) { if (MX.dir < 0) MX.dir = 1; else { MX.sort = null; MX.dir = -1; } } else { MX.sort = k; MX.dir = -1; }
      renderMatrix();
    }));
    tb.querySelectorAll('tr.row').forEach((tr) => {
      const go = () => { MX.open = MX.open === tr.dataset.sid ? null : tr.dataset.sid; renderMatrix(); };
      tr.addEventListener('click', go);
      tr.addEventListener('keydown', (e) => { if (e.key === 'Enter') go(); });
    });
    if (MX.open) openMatrixRow(MX.open);
  }
  async function openMatrixRow(sid) {
    const el = $('#mxOpen'); if (!el) return;
    const r = B(sid);
    try {
      const h = await history([sid], 800);
      const pts = h[sid] || [];
      const bands = [];
      lineChart(el, {
        aria: r.name, series: [{ key: sid, label: r.short, color: 'var(--s1)', data: pts, area: r.chg_mode === 'pct' }],
        yFmt: (v) => lvl(r, v), hLines: isNum(r.ma200) ? [{ y: r.ma200, color: 'rgba(245,166,35,0.45)', label: '200-day avg' }] : [], bands,
      });
    } catch (e) { el.innerHTML = '<div class="empty">History unavailable</div>'; }
  }
  function buildMatrixControls() {
    const f = $('#mxFilter');
    f.innerHTML = [['all', 'All']].concat(MX_GROUPS.map(([g, l]) => [g, l.split(' ')[0]])).map(([k, l]) =>
      `<button type="button" class="chip" data-k="${k}" aria-pressed="${MX.filter === k}">${esc(l)}</button>`).join('');
    f.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => {
      MX.filter = b.dataset.k; f.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', x === b)); renderMatrix();
    }));
    const m = $('#mxMode');
    m.innerHTML = [['sigma', 'σ-adjusted colour'], ['raw', 'Raw colour']].map(([k, l]) =>
      `<button type="button" class="chip" data-k="${k}" aria-pressed="${MX.mode === k}">${esc(l)}</button>`).join('');
    m.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => {
      MX.mode = b.dataset.k; m.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', x === b)); renderMatrix();
    }));
  }

  /* ── rates ── */
  const UST = [['yc.us.1m', 1 / 12, '1M'], ['yc.us.3m', 0.25, '3M'], ['yc.us.6m', 0.5, '6M'], ['yc.us.1y', 1, '1Y'],
    ['yc.us.2y', 2, '2Y'], ['yc.us.3y', 3, '3Y'], ['yc.us.5y', 5, '5Y'], ['yc.us.7y', 7, '7Y'], ['yc.us.10y', 10, '10Y'],
    ['yc.us.20y', 20, '20Y'], ['yc.us.30y', 30, '30Y']];
  const G10 = [['yc.us.10y', 'US'], ['yc.de.10y', 'Germany'], ['yc.gb.10y', 'UK'], ['yc.jp.10y', 'Japan'], ['yc.no.10y', 'Norway'],
    ['yc.se.10y', 'Sweden'], ['yc.ca.10y', 'Canada'], ['yc.au.10y', 'Australia'], ['yc.ea.10y', 'Euro AAA']];
  const G10_HL = { 'yc.us.10y': 'var(--s1)', 'yc.no.10y': 'var(--s2)' };
  async function renderRates() {
    const ids = UST.map((u) => u[0]).concat(G10.map((g) => g[0]));
    let h;
    try { h = await history(ids, 400); } catch (e) { $('#ustCurve').innerHTML = '<div class="empty">History unavailable</div>'; return; }
    // curve snapshots: today, 1 month, 1 year ago (ordinal ramp — one hue, three lightness steps)
    const at = (pts, when) => { let v = null; for (const p of pts) { if (p[0] <= when) v = p[1]; else break; } return v; };
    const last = d3.max(UST, (u) => { const p = h[u[0]]; return p && p.length ? p[p.length - 1][0] : null; });
    if (last) {
      const snaps = [['Today', last, '#6fd0ff', 2.4], ['1 month ago', addDays(last, -30), '#2b8fbd', 1.8], ['1 year ago', addDays(last, -365), '#29546b', 1.8]];
      const series = snaps.map(([lab, when, col, w]) => ({ key: lab, label: lab, color: col, width: w,
        data: UST.map((u) => [u[1], at(h[u[0]] || [], when)]).filter((p) => isNum(p[1])) }));
      $('#ustLegend').innerHTML = series.map((s) => `<span><i style="background:${s.color}"></i>${esc(s.label)}</span>`).join('');
      $('#ustAsof').textContent = 'as of ' + dLong(last);
      lineChart($('#ustCurve'), { aria: 'US Treasury yield curve', xType: 'num', series, endLabels: false,
        yFmt: (v) => fmt(v, 2) + '%', xTicks: UST.filter((u) => ['3M', '1Y', '2Y', '5Y', '10Y', '20Y', '30Y'].includes(u[2])).map((u) => [u[1], u[2]]),
        xLabel: (x) => (UST.find((u) => Math.abs(u[1] - x) < 1e-6) || [0, 0, fmt(x, 1) + 'y'])[2] + ' maturity' });
    }
    // 10Y comparison — emphasis: US + Norway in colour, the rest context grey
    const g10 = (hl) => G10.map(([id, lab]) => ({ key: id, label: lab, data: (h[id] || []).filter((p) => p[0] >= addDays(new Date(), -370)),
      color: hl && hl === id ? 'var(--s3)' : G10_HL[id] || 'var(--s-muted)', muted: !(G10_HL[id] || hl === id), width: hl === id ? 2.4 : undefined }));
    const drawG10 = (hl) => lineChart($('#g10Chart'), { aria: '10-year government yields', series: g10(hl), yFmt: (v) => fmt(v, 1) + '%',
      tipFmt: (se, v) => fmt(v, 2) + '%' });
    drawG10(null);
    $('#g10Legend').innerHTML = G10.map(([id, lab]) => {
      const r = B(id);
      return `<span data-id="${id}" style="cursor:pointer"><i style="background:${G10_HL[id] || 'var(--s-muted)'}"></i>${esc(lab)} <span class="faint num">${r ? fmt(r.last, 2) + '%' : ''}</span></span>`;
    }).join('');
    $$('#g10Legend span[data-id]').forEach((s) => {
      s.addEventListener('pointerenter', () => drawG10(s.dataset.id));
      s.addEventListener('pointerleave', () => drawG10(null));
    });
    // spread tiles
    const ids2 = ['der.us_2s10s', 'der.us_3m10y', 'der.us_5s30s', 'der.us_be10', 'yc.usr.10y', 'mm.sofr', 'der.de_2s10s',
      'der.ea_frag', 'der.us_de_10y', 'der.us_jp_10y', 'der.no_de_10y', 'cr.us_hy_oas', 'cr.us_ig_oas', 'cr.eu_hy_oas',
      'fc.nfci', 'fc.stlfsi', 'der.net_liq', 'liq.rrp'];
    $('#spreadTiles').innerHTML = ids2.map(B).filter(Boolean).map((r) => tile(r, { chgKey: 'chg_1m', chgLab: '1M' })).join('');
  }
  function tile(r, o = {}) {
    const k = o.chgKey || 'chg_1d';
    return `<div class="tile" title="${esc(r.name)}"><div class="tl">${esc(r.short)}${r.stale ? ' <span class="stale-tag">STALE</span>' : ''}</div>
      <div class="tv">${esc(lvl(r))}</div>
      <div class="ts"><span class="${cls(r[k])}">${esc(chg(r, r[k]))} ${esc(o.chgLab || '1D')}</span>${o.extra ? `<span class="muted">${o.extra(r)}</span>` : ''}</div>
      ${spark(r.spark, { w: 160, h: 26, fluid: true })}</div>`;
  }

  /* ── central banks ── */
  const PB = { sort: 'region', dir: 1 };
  function policyRows() {
    const rows = [];
    for (const r of S.boardList) {
      if (r.asset_class !== 'policy') continue;
      const m = r.meta || {};
      const cc = r.country;
      const doc = S.docs.get(cc);
      rows.push({ r, cc, bank: (r.series_meta && r.series_meta.bank) || r.short, region: r.region || '', rate: r.last,
        step_bp: m.step_bp, step_date: m.step_date, hikes: m.hikes_12m || 0, cuts: m.cuts_12m || 0, net: m.net_bp_12m || 0,
        real: doc && isNum(doc.real_rate) ? doc.real_rate : null, range: m.range, stale: r.stale });
    }
    return rows;
  }
  function renderPolicy() {
    const rows = policyRows();
    if (!rows.length) { $('#policyBoard').innerHTML = '<tr><td class="empty">No data</td></tr>'; return; }
    // 90-day tilt
    let hk = 0, ct = 0;
    const cut90 = addDays(new Date(), -90);
    for (const x of rows) if (x.step_date && pDate(x.step_date) >= cut90) (x.step_bp > 0 ? hk++ : ct++);
    $('#policyTilt').textContent = `last 90 days: ${ct} cut(s) · ${hk} hike(s) among ${rows.length} banks`;
    // map
    const pts = rows.filter((x) => isNum(x.real));
    mount($('#policyMap'), (el) => drawPolicyMap(el, pts));
    // board
    const sorters = { region: (a, b) => a.region.localeCompare(b.region) || b.rate - a.rate, bank: (a, b) => a.bank.localeCompare(b.bank),
      rate: (a, b) => a.rate - b.rate, move: (a, b) => (pDate(a.step_date) || 0) - (pDate(b.step_date) || 0),
      net: (a, b) => a.net - b.net, real: (a, b) => (isNum(a.real) ? a.real : -99) - (isNum(b.real) ? b.real : -99) };
    const sorted = rows.slice().sort((a, b) => sorters[PB.sort](a, b) * PB.dir);
    const th = (k, l, r) => `<th data-k="${k}" style="cursor:pointer${r ? '' : ';text-align:left'}">${esc(l)}${PB.sort === k ? (PB.dir < 0 ? ' ▾' : ' ▴') : ''}</th>`;
    $('#policyBoard').innerHTML = `<thead><tr>${th('bank', 'Central bank')}${th('rate', 'Rate', 1)}${th('move', 'Last move', 1)}${th('net', '12 months', 1)}${th('real', 'Real', 1)}<th>1 year</th></tr></thead><tbody>` +
      sorted.map((x) => `<tr class="${x.cc === 'NO' ? 'hl' : ''}"><td class="bk">${esc(x.bank)}<small>${esc(x.cc)}</small>${x.stale ? '<span class="stale-tag">STALE</span>' : ''}</td>
        <td>${x.range ? fmt(x.range[0], 2) + '–' + fmt(x.range[1], 2) : fmt(x.rate, 2)}%</td>
        <td>${x.step_date ? `<span class="${cls(x.step_bp)}">${sgn(x.step_bp, 0, 'bp')}</span> <span class="faint">${esc(dShort(pDate(x.step_date)))} ’${esc(x.step_date.slice(2, 4))}</span>` : '<span class="faint">—</span>'}</td>
        <td><span class="${cls(x.net)}">${sgn(x.net, 0, 'bp')}</span> <span class="faint">${x.hikes}↑ ${x.cuts}↓</span></td>
        <td class="${cls(x.real)}">${isNum(x.real) ? sgn(x.real, 1) : '—'}</td>
        <td>${spark((x.r.spark || []).slice(-120), { w: 90, h: 18, fill: false, color: 'var(--s1)' })}</td></tr>`).join('') + '</tbody>';
    $$('#policyBoard th[data-k]').forEach((t) => t.addEventListener('click', () => {
      const k = t.dataset.k; PB.dir = PB.sort === k ? -PB.dir : (k === 'bank' || k === 'region' ? 1 : -1); PB.sort = k; renderPolicy();
    }));
  }
  function drawPolicyMap(el, pts) {
    const W = el.clientWidth, H = el.clientHeight || 380;
    if (!pts.length || W < 100) { el.innerHTML = '<div class="empty">No data</div>'; return; }
    const m = { t: 16, r: 22, b: 34, l: 42 };
    // robust domains: a couple of extreme banks (Argentina's −1 000 bp year) would otherwise squash
    // everyone else into the middle — they are pinned to the edge with a ‹ › marker instead
    const qt = (arr, p) => d3.quantile(arr.slice().sort(d3.ascending), p);
    const nets = pts.map((p) => p.net), reals = pts.map((p) => p.real);
    const xm = Math.max(100, Math.abs(qt(nets, 0.06)), Math.abs(qt(nets, 0.94))) * 1.3;
    const ym = Math.max(2, Math.abs(qt(reals, 0.05)), Math.abs(qt(reals, 0.95))) * 1.3;
    const x = d3.scaleLinear().domain([-xm, xm]).range([m.l, W - m.r]).nice();
    const y = d3.scaleLinear().domain([-ym, ym]).range([H - m.b, m.t]).nice();
    const [x0d, x1d] = x.domain(), [y0d, y1d] = y.domain();
    let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="Central bank policy map">`;
    for (const t of y.ticks(5)) s += `<line x1="${m.l}" x2="${W - m.r}" y1="${y(t)}" y2="${y(t)}" stroke="var(--grid)"/><text x="${m.l - 6}" y="${y(t) + 3}" text-anchor="end" fill="var(--text3)" font-size="9.5">${esc(sgn(t, 0))}</text>`;
    for (const t of x.ticks(6)) s += `<text x="${x(t)}" y="${H - m.b + 14}" text-anchor="middle" fill="var(--text3)" font-size="9.5">${esc(sgn(t, 0))}</text>`;
    s += `<line x1="${x(0)}" x2="${x(0)}" y1="${m.t}" y2="${H - m.b}" stroke="var(--axis)"/><line x1="${m.l}" x2="${W - m.r}" y1="${y(0)}" y2="${y(0)}" stroke="var(--axis)"/>`;
    const q = (tx, ty, lab, anchor) => `<text x="${tx}" y="${ty}" text-anchor="${anchor}" fill="var(--text4)" font-size="9" letter-spacing="1">${esc(lab)}</text>`;
    s += q(W - m.r - 4, m.t + 10, 'TIGHTENING · RESTRICTIVE', 'end') + q(m.l + 6, m.t + 10, 'EASING · STILL RESTRICTIVE', 'start') +
      q(m.l + 6, H - m.b - 8, 'EASING · ACCOMMODATIVE', 'start') + q(W - m.r - 4, H - m.b - 8, 'TIGHTENING · STILL LOOSE', 'end');
    s += `<text x="${(m.l + W - m.r) / 2}" y="${H - 4}" text-anchor="middle" fill="var(--text3)" font-size="9.5">net change over 12 months (bp)</text>`;
    s += `<text transform="translate(11,${(m.t + H - m.b) / 2}) rotate(-90)" text-anchor="middle" fill="var(--text3)" font-size="9.5">real policy rate (pp)</text>`;
    const major = new Set(['US', 'XM', 'GB', 'JP', 'CN']);
    pts.forEach((p, i) => {
      const pinX = p.net < x0d ? -1 : p.net > x1d ? 1 : 0, pinY = p.real < y0d ? -1 : p.real > y1d ? 1 : 0;
      const px = x(clamp(p.net, x0d, x1d)), py = y(clamp(p.real, y0d, y1d));
      const hl = p.cc === 'NO';
      const col = hl ? 'var(--s2)' : major.has(p.cc) ? 'var(--s1)' : '#5d7c93';
      const pin = (pinX < 0 ? '‹' : pinX > 0 ? '›' : '') + (pinY > 0 ? '˄' : pinY < 0 ? '˅' : '');
      s += `<g class="pm" data-i="${i}"><circle cx="${px}" cy="${py}" r="12" fill="transparent"/>
        <circle cx="${px}" cy="${py}" r="${hl || major.has(p.cc) ? 5 : 4}" fill="${col}" stroke="#0b0f17" stroke-width="2"/>
        ${(hl || major.has(p.cc) || pin || Math.abs(p.net) > xm * 0.35 || Math.abs(p.real) > ym * 0.4)
          ? `<text x="${px + (pinX > 0 ? -8 : 7)}" y="${py - 6}" text-anchor="${pinX > 0 ? 'end' : 'start'}" fill="${hl ? 'var(--amber)' : 'var(--text3)'}" font-size="9">${esc((p.cc === 'XM' ? 'EA' : p.cc) + (pin ? ' ' + pin : ''))}</text>` : ''}</g>`;
    });
    s += `<text x="${W - m.r}" y="${H - m.b - 22}" text-anchor="end" fill="var(--text4)" font-size="8.5">‹ › ˄ ˅ = beyond the axis, pinned to the edge</text>`;
    el.innerHTML = s + '</svg>';
    el.querySelectorAll('g.pm').forEach((g) => {
      const p = pts[+g.dataset.i];
      g.addEventListener('pointermove', (ev) => {
        const r = el.getBoundingClientRect();
        tipAt(el, `<div class="td">${esc(p.bank)}</div>${trow('var(--s1)', fmt(p.rate, 2) + '%', 'policy rate')}${trow('var(--s1)', sgn(p.net, 0, 'bp'), '12-month change')}${trow('var(--s1)', sgn(p.real, 2, 'pp'), 'real rate')}${p.step_date ? trow('var(--s1)', sgn(p.step_bp, 0, 'bp'), 'last move ' + dLong(pDate(p.step_date))) : ''}`,
          ev.clientX - r.left, ev.clientY - r.top);
      });
      g.addEventListener('pointerleave', () => tipHide(el));
    });
  }

  /* ── currencies ── */
  let FXWIN = 'chg_1m';
  function renderFx() {
    const box = $('#fxWin');
    if (!box.children.length) {
      box.innerHTML = [['chg_1d', '1D'], ['chg_1w', '1W'], ['chg_1m', '1M'], ['chg_ytd', 'YTD'], ['chg_1y', '1Y']].map(([k, l]) =>
        `<button type="button" class="chip" data-k="${k}" aria-pressed="${k === FXWIN}">${l}</button>`).join('');
      box.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => {
        FXWIN = b.dataset.k; box.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', x === b)); renderFx();
      }));
    }
    const seen = new Set(), items = [];
    for (const r of S.boardList) {
      if (r.asset_class !== 'fx' || !r.meta || !r.meta.strength || r.series_id === 'fx.eurnok') continue;
      const ccy = r.meta.ccy;
      if (seen.has(ccy)) continue;
      seen.add(ccy);
      items.push({ label: ccy, value: r.meta.strength[FXWIN], sub: `${r.short} ${lvl(r)}`, hl: ccy === 'NOK' });
    }
    items.sort((a, b) => (b.value ?? -99) - (a.value ?? -99));
    hbars($('#fxBars'), { items, diverging: true, fmt: (v) => sgn(v, 2, '%'), labelW: 44, rowH: 21 });
    const t = ['fx.dxy', 'der.em_fx', 'fx.i44', 'fx.eurusd', 'fx.usdjpy', 'fx.usdcny'].map(B).filter(Boolean);
    $('#fxTiles').innerHTML = t.map((r) => tile(r, { chgKey: 'chg_1m', chgLab: '1M', w: 130 })).join('');
    history(['fx.dxy', 'der.em_fx'], 380).then((h) => {
      const idx = (pts) => { const p0 = pts.find((p) => isNum(p[1])); return p0 ? pts.map((p) => [p[0], p[1] / p0[1] * 100]) : []; };
      const s = [{ key: 'dxy', label: 'DXY', color: 'var(--s1)', data: idx(h['fx.dxy'] || []) },
        { key: 'em', label: 'EM FX', color: 'var(--s2)', data: idx(h['der.em_fx'] || []) }];
      $('#dxyLegend').innerHTML = s.map((x) => `<span><i style="background:${x.color}"></i>${x.label === 'EM FX' ? 'EM FX basket (BRL MXN ZAR INR KRW CNY)' : x.label}</span>`).join('') + '<span class="faint">indexed = 100 a year ago</span>';
      lineChart($('#dxyChart'), { aria: 'Dollar vs EM currencies', series: s, yFmt: (v) => fmt(v, 0), tipFmt: (se, v) => fmt(v, 1), endLabels: true });
    }).catch(() => {});
  }

  /* ── commodities & vol ── */
  function renderCommodities() {
    // LME aluminium comes from Westmetall (the price Hydro sells at); its 3-month and stock series stay off the tiles
    const cmd = S.boardList.filter((r) => (r.asset_class === 'commodity' && (r.source === 'yahoo' || r.series_id === 'cmd.lme_al'))
      || r.asset_class === 'shipping');
    $('#cmdTiles').innerHTML = cmd.map((r) => tile(r, { chgKey: 'chg_1d', extra: (x) => `${esc(chg(x, x.chg_1m))} 1M` })).join('');
    if (window.PricePath && !renderCommodities.paths) {          // the futures curves, once: they change twice a day
      renderCommodities.paths = true; $('#cmdPathKey').innerHTML = PricePath.KEY();
      PricePath.draw($('#cmdPaths'), ['cmd.brent', 'cmd.ttf', 'cmd.natgas', 'cmd.copper'].map((sid) => ({ sid })), { until: new Date(Date.now() + 750 * 864e5).toISOString().slice(0, 10) }).then((n) => { $('#cmdPathKey').hidden = !n; }); PricePath.years($('#cmdYears'));
    }
    const vol = S.boardList.filter((r) => r.asset_class === 'vol');
    $('#volTiles').innerHTML = vol.map((r) => tile(r, { chgKey: 'chg_1d',
      extra: (x) => (isNum(x.pctile_5y) ? `${fmt(x.pctile_5y * 100, 0)}th pct 5y` : '') })).join('');
  }

  /* ── geopolitics ── */
  function renderGeo() {
    const box = $('#hotList');
    const hs = S.hot.slice(0, 14);
    if (!hs.length) { box.innerHTML = '<div class="empty">No GDELT data yet</div>'; }
    else {
      $('#geoAsof').textContent = 'GDELT day ' + dLong(pDate(hs[0].latest_date));
      box.innerHTML = hs.map((h) => {
        const dy = goodDyad(h.top_dyads), src = (h.top_sources || [])[0];
        // Each part is escaped where it is built. The old index-based rule escaped whichever part came
        // first, so a row without a dyad printed its source link as markup (South Africa, 2026-09-29).
        // No two-sided dyad → the top story's headline says what's happening instead.
        const what = dy ? title(dy.a1) + ' → ' + title(dy.a2) + ' · ' + dy.label.toLowerCase() : (src && src.title) || '';
        const link = src ? `<a href="${esc(safeUrl(src.url))}" target="_blank" rel="noopener nofollow"${src.title ? ` title="${esc(src.title)}"` : ''}>${esc(src.domain)}</a>` : '';
        const sub = (what ? `<span class="hs-what">${esc(what)}</span>` : '') + (what && link ? '<span class="hs-dot">·</span>' : '') + link;
        const spikeCls = isNum(h.spike) && h.spike >= 2 ? 'dn' : isNum(h.spike) && h.spike >= 1.4 ? '' : 'muted';
        return `<div class="hs-row" data-iso="${esc(h.iso2 || '')}" role="button" tabindex="0">
          <span class="hs-rk">${h.rank}</span>
          <span style="min-width:0"><div class="hs-nm">${esc(h.name)}</div><div class="hs-sub">${sub}</div></span>
          <span><div class="tbar"><i style="width:${clamp(h.tension, 0, 100)}%;background:${LAYERS.tension.scale(h.tension / 100)}"></i></div>
            <div class="spk" style="text-align:left;margin-top:3px">${fmt(h.tension, 0)}<span class="faint">/100</span></div></span>
          <span class="spk ${spikeCls}">${isNum(h.spike) ? fmt(h.spike, 1) + '×' : '—'}</span>
          <span class="spkcol">${spark(h.spark, { w: 118, h: 24, color: 'var(--dn)', dirColor: false })}</span></div>`;
      }).join('');
      box.querySelectorAll('.hs-row').forEach((row) => {
        const go = () => { const d = S.docs.get(row.dataset.iso); if (d) openDrawer(d); };
        row.addEventListener('click', (e) => { if (e.target.closest('a')) return; go(); });
        row.addEventListener('keydown', (e) => { if (e.key === 'Enter') go(); });
      });
    }
    // global pulse (small multiples)
    const P = [['conflict_articles', 'Material conflict'], ['violence_articles', 'Fighting & assault'], ['protest_articles', 'Protests'],
      ['coerce_articles', 'Coercion'], ['threat_articles', 'Threats'], ['posture_articles', 'Military posture'],
      ['sanction_articles', 'Sanctions & embargoes'], ['coop_articles', 'Cooperation']];
    const g = S.geoGlobal.slice().sort((a, b) => (a.obs_date < b.obs_date ? -1 : 1));
    const pb = $('#pulse');
    if (!g.length) { pb.innerHTML = '<div class="empty">No data yet</div>'; return; }
    pb.innerHTML = P.map(([k, lab]) => `<div><div class="tl muted" style="font-size:9px;letter-spacing:.14em;text-transform:uppercase;display:flex;justify-content:space-between"><span>${esc(lab)}</span><span id="pv_${k}" class="num"></span></div><div class="chart" id="pc_${k}" style="height:58px"></div></div>`).join('');
    for (const [k, lab] of P) {
      const pts = g.map((r) => [pDate(r.obs_date), r[k]]);
      const ma = pts.map((p, i) => [p[0], i >= 6 ? d3.mean(pts.slice(i - 6, i + 1), (q) => q[1]) : null]);
      const lastMa = ma[ma.length - 1][1], base = d3.mean(pts.slice(-97, -7), (q) => q[1]);
      const rel = isNum(lastMa) && base ? (lastMa / base - 1) * 100 : null;
      $('#pv_' + k).innerHTML = `${fmt(lastMa, 0)}/d <span class="${rel > 15 ? 'dn' : rel < -15 ? 'up' : 'muted'}">${sgn(rel, 0, '%')}</span>`;
      lineChart($('#pc_' + k), { aria: lab, margin: { l: 4, r: 4, t: 4, b: 4 }, yFmt: () => '', series: [
        { key: 'd', label: 'daily', color: 'var(--s-muted)', data: pts, muted: true, width: 1 },
        { key: 'm', label: '7-day mean', color: k === 'coop_articles' ? 'var(--s1)' : 'var(--s3)', data: ma }],
        tipFmt: (se, v) => fmt(v, 0) + ' articles' });
      $('#pc_' + k).querySelectorAll('svg text').forEach((t) => t.remove());
    }
  }
  function renderHazards() {
    const box = $('#hazList');
    const hz = S.hazards;
    if (!hz.length) { box.innerHTML = '<div class="empty">No orange or red GDACS alerts are current.</div>'; return; }
    const kind = { TC: 'Tropical cyclone', EQ: 'Earthquake', FL: 'Flood', VO: 'Volcano', DR: 'Drought', WF: 'Wildfire' };
    box.innerHTML = hz.map((z) => `<div class="hz-row"><span class="hz-lv ${esc(z.alert_level)}">${esc(z.alert_level)}</span>
      <span style="min-width:0"><span class="hz-n">${z.url ? `<a href="${esc(safeUrl(z.url))}" target="_blank" rel="noopener" style="text-decoration:none">${esc(z.name || kind[z.eventtype])}</a>` : esc(z.name || kind[z.eventtype])}</span>
      <span class="hz-s"> · ${esc(kind[z.eventtype] || z.eventtype)}${z.country ? ' · ' + esc(z.country) : ''}${z.from_date ? ' · since ' + esc(dShort(pDate(z.from_date))) : ''}</span>
      ${z.severity && !/^magnitude 0\b/i.test(z.severity) ? `<div class="hz-s">${esc(z.severity)}</div>` : ''}</span></div>`).join('');
  }

  /* ── shipping ── */
  function renderShipping() {
    const box = $('#chokeGrid');
    const cps = S.choke.filter((c) => (c.ref_vessels || 0) >= 3000);
    if (!cps.length) { box.innerHTML = '<div class="empty">No PortWatch data yet</div>'; return; }
    $('#shipAsof').textContent = 'week to ' + dLong(pDate(cps[0].latest_date));
    box.innerHTML = cps.map((c) => `<div class="cp">
      <div class="cp-h"><span class="cp-n">${esc(c.name)}</span><span class="cp-s ${esc(c.status)}">${esc(c.status)}</span></div>
      <div class="cp-v"><span><b class="num">${fmt(c.avg7, 0)}</b><span class="muted">/day</span></span>
        <span class="${cls(c.vs_ly)}">${pctTxt(c.vs_ly)} y/y</span><span class="muted">${pctTxt(c.vs_ref)} vs 2023</span></div>
      ${spark(c.spark, { w: 220, h: 34, ref: c.spark_ly, dirColor: false, fluid: true })}
      <div class="muted" style="font-size:9.5px">tankers ${pctTxt(c.tanker_vs_ly)} · containers ${pctTxt(c.container_vs_ly)} · vs 90d ${pctTxt(c.vs_base)}</div>
    </div>`).join('');
  }

  /* ── tanker earnings: each release says how much of the next quarter's spot days is already fixed, and at what rate
     (ENEXT T-40: api.shipping_guidance, parsed from the releases); our Q4 2026 nowcast is frozen in
     data/shipping/q4-2026-nowcast.json (ENEXT research/shipping/frozen) and graded on the February reports ── */
  const SHIPCO = { FRO: 'Frontline', OET: 'Okeanis Eco Tankers', BWLPG: 'BW LPG', HAFNI: 'Hafnia' };
  async function renderTankers() {
    const box = $('#tankerBox'); if (!box) return;
    let rows, frozen;
    try {
      [rows, frozen] = await Promise.all([
        api('shipping_guidance?select=ticker,report_date,reported_q,segment,reported_tce,guided_q,booked_pct,booked_rate,basis&order=report_date.asc'),
        fetch('data/shipping/q4-2026-nowcast.json').then((r) => (r.ok ? r.json() : null)).catch(() => null),
      ]);
    } catch (e) { box.innerHTML = '<div class="empty">Tanker guidance unavailable</div>'; return; }
    if (!rows || !rows.length) { box.innerHTML = '<div class="empty">No tanker guidance yet</div>'; return; }
    // what each guided quarter achieved: the next release's reported TCE for that quarter and segment
    const achieved = new Map(rows.filter((r) => r.reported_tce != null).map((r) => [`${r.ticker}|${r.segment}|${r.reported_q}`, +r.reported_tce]));
    const groups = new Map();
    for (const r of rows) { const k = `${r.ticker}|${r.segment}`; if (!groups.has(k)) groups.set(k, []); groups.get(k).push(r); }
    const nc = new Map(((frozen && frozen.nowcast) || []).map((n) => [`${n.ticker}|${n.segment}`, n]));
    const usd = (v) => (isNum(v) ? '$' + fmt(v / 1000, v >= 1e5 ? 0 : 1) + 'k' : '—');
    let below = 0, pairs = 0; const byT = {};
    const SEGORD = ['VLCC', 'Suezmax', 'LR2', 'VLGC', 'Fleet'], CO = Object.keys(SHIPCO);
    const latestQ = rows.map((r) => r.guided_q).sort().pop();
    const body = [...groups.entries()].sort(([a], [b]) => {
      const [ta, sa] = a.split('|'), [tb, sb] = b.split('|');
      return (CO.indexOf(ta) - CO.indexOf(tb)) || (SEGORD.indexOf(sa) - SEGORD.indexOf(sb));
    }).map(([k, rs]) => {
      const [t, seg] = k.split('|');
      const last = rs[rs.length - 1], n = nc.get(k), old = last.guided_q < latestQ;
      const hist = rs.filter((r) => r.booked_rate && achieved.has(`${t}|${seg}|${r.guided_q}`))
        .map((r) => ({ q: r.guided_q, ratio: achieved.get(`${t}|${seg}|${r.guided_q}`) / +r.booked_rate }));
      hist.forEach((h) => { const b = (byT[t] ||= [0, 0]); pairs += 1; b[1] += 1; if (h.ratio < 1) { below += 1; b[0] += 1; } });
      const dots = hist.slice(-12).map((h) => `<span title="${esc(h.q)}: achieved ${sgn((h.ratio - 1) * 100, 0, '%')} vs booked" style="display:inline-block;width:6px;height:6px;border-radius:50%;margin-right:2px;background:${h.ratio < 1 ? 'var(--red)' : 'var(--green)'}"></span>`).join('');
      const med = hist.length ? hist.map((h) => h.ratio).sort((a, b) => a - b)[Math.floor(hist.length / 2)] : null;
      return `<tr${old ? ' style="opacity:.55" title="its later releases are not read yet"' : ''}><td>${esc(SHIPCO[t] || t)} <span class="faint">${esc(seg)}${old ? ' · later releases not read yet' : ''}</span></td>
        <td class="r">${usd(last.reported_tce)} <span class="faint">${esc(last.reported_q || '')}</span></td>
        <td class="r">${isNum(+last.booked_pct) ? fmt(last.booked_pct * 100, 0) + ' %' : '—'} <span class="faint">of ${esc(last.guided_q)}</span></td>
        <td class="r"><b>${usd(+last.booked_rate)}</b></td>
        <td class="r">${n ? `<b>${usd(+n.primary)}</b>` : '<span class="faint">—</span>'}</td>
        <td>${dots}${med != null ? ` <span class="muted">median ${sgn((med - 1) * 100, 0, '%')}</span>` : ''}</td></tr>`;
    }).join('');
    box.innerHTML = `<div style="overflow-x:auto"><table class="ht"><tr><th>Company · segment</th><th class="r">Last quarter achieved</th>
      <th class="r">Booked so far</th><th class="r">At</th><th class="r">Our nowcast</th><th>Achieved vs booked, by quarter</th></tr>${body}</table></div>`;
    const lastRel = rows.map((r) => r.report_date).sort().pop();
    $('#tankerAsof').textContent = `spot TCE a day · releases to ${dLong(pDate(lastRel))}` + (frozen ? ` · nowcast frozen ${dLong(pDate(frozen.frozen_at))}` : '');
    const cons = ((frozen && frozen.consensus_eps_0q) || []).map((c) => `${esc(SHIPCO[c.ticker] || c.ticker)} ${fmt(+c.eps_avg, 2)} ${esc(c.ccy)} (${c.analysts})`).join(' · ');
    $('#tankerNote').innerHTML = `Each quarterly release says what share of the next quarter's spot days is already fixed and at what rate. ` +
      `Since 2024 the quarter landed below the booked rate in <b>${below} of ${pairs}</b> segment-quarters (red dots)` +
      (byT.FRO ? `, Frontline in ${byT.FRO[0] === byT.FRO[1] ? 'every one of its ' + byT.FRO[1] : byT.FRO[0] + ' of ' + byT.FRO[1]}` : '') +
      `, so our nowcast applies the shortfall each company showed before (in the back-test Frontline's error fell to 5.7 % from 18.3 % on the booked rate alone). ` +
      `A free daily spot rate would sharpen the unbooked days; there isn't one, and the crude-freight index never helped. ` +
      (cons ? `Q4 EPS consensus when frozen: ${cons}. ` : '') + `Graded on the Q4 reports in February.`;
  }
  /* ── SalMar's Q4 from the salmon price (ENEXT T-54, worldintel/nowcast/seafood.py: EBIT/kg, no EPS) ── */
  async function renderSalmonCard() {
    const el = $('#salmonCard'); if (!el) return;
    const rows = await api('nowcast_latest?ticker=eq.SALM&select=variant,fiscal_year,period,report_date,asof_date,ebitda,segments').catch(() => null);
    const g = (rows || []).find((r) => r.variant === 'guided'); if (!g) return;
    const kg = (g.segments || []).find((s) => s.key === 'NO_EBIT_KG'), ssb = (rows || []).find((r) => r.variant === 'ssb_only');
    const kg2 = ssb && (ssb.segments || []).find((s) => s.key === 'NO_EBIT_KG');
    const cs = (rows || []).find((r) => r.variant === 'contract'), kg3 = cs && (cs.segments || []).find((s) => s.key === 'NO_EBIT_KG');   // C′, ENEXT T-68
    if (!kg) return;
    el.innerHTML = `<b>What it says for SalMar's ${esc(g.period)} ${esc(g.fiscal_year)}:</b> Norway EBIT <b>${fmt(+kg.value, 2)} NOK/kg</b> ` +
      `(${fmt(+kg.low, 2)}–${fmt(+kg.high, 2)})${kg2 ? `, ${fmt(+kg2.value, 2)} on the price alone` : ''}` +
      `${kg3 ? ` and ${fmt(+kg3.value, 2)} with the guided contract share (C′, graded beside it)` : ''}, about ${fmt(+g.ebitda, 0)} MNOK. ` +
      `Recorded daily from this price until the report${g.report_date ? ` (${dLong(pDate(g.report_date))})` : ''}; analysts publish no EBIT/kg consensus to beat.`;
  }


  /* ═══ COMPANIES IN THE PHYSICAL WORLD (ENEXT worldintel/sources/company.py, sql/company_watch.sql) ════════════
     The register (api.company_assets) on the globe and in a list, disasters within reach of an asset
     (api.asset_hazards), the alumina that feeds Hydro's smelters (World series tr.*), and how the airlines fly today
     from Avinor's departures (api.airline_day). Company colours: the page's validated categorical slots. */
  const CO_HEX = { NHY: '#cb7f00', EQNR: '#23a2d5', YAR: '#c14489', ODL: '#9aa7bd' };
  const CO_VAR = { NHY: 'var(--s2)', EQNR: 'var(--s1)', YAR: 'var(--s3)', MOWI: '#fa8072', SALM: '#fa8072', LSG: '#fa8072', GSF: '#fa8072' };
  // the dossier is keyed by ISIN (api.instruments); Norse Atlantic isn't in the instrument list
  const DOSSIER = { NHY: 'NO0005052605', EQNR: 'NO0010096985', YAR: 'NO0010208051', MOWI: 'NO0003054108', SALM: 'NO0010310956',
    LSG: 'NO0003096208', GSF: 'NO0010365521', NAS: 'NO0010196140', ODL: 'BMG671801022', BORR: 'BMG1466R1732' };
  const HZ_KIND = { TC: 'Tropical cyclone', EQ: 'Earthquake', FL: 'Flood', VO: 'Volcano', DR: 'Drought', WF: 'Wildfire' };
  const KIND_G = { smelter: '▣', refinery: '◍', mine: '△', port: '⚓', plant: '⚙', terminal: '◎', rig: '⊤' };
  const KIND_N = { smelter: 'smelters', refinery: 'refineries', mine: 'mines', port: 'ports', plant: 'plants', terminal: 'terminals', rig: 'rigs' };
  function nearestHazard() {
    const m = new Map();
    for (const h of S.assetHaz || []) { const c = m.get(h.asset_id); if (!c || +h.km < +c.km) m.set(h.asset_id, h); }
    return m;
  }
  function assetMarkers() {
    const near = nearestHazard();
    return (S.assets || []).map((a) => Object.assign({}, a, { color: CO_HEX[a.ticker] || '#a4adbf',
      short: a.name.replace(/^(Hydro|Yara|Equinor) /, ''), alert: near.get(a.asset_id) || null }));
  }
  let CO_READY = null;
  const openUnder = () => { const d = $('#under'); if (d) d.open = true; return CO_READY || (CO_READY = renderCompanies()); };
  async function flashAsset(id) {
    await openUnder();
    const row = document.querySelector(`#assetBox [data-asset="${CSS.escape(id)}"]`);
    if (!row) return;
    row.classList.remove('flash'); void row.offsetWidth; row.classList.add('flash');
  }
  const AIRLINE = { DY: 'Norwegian', D8: 'Norwegian (Sweden, Intl.)', WF: 'Widerøe', N0: 'Norse Atlantic', SK: 'SAS',
    KL: 'KLM', LH: 'Lufthansa', AY: 'Finnair', BA: 'British Airways', FR: 'Ryanair', W6: 'Wizz Air', U2: 'easyJet',
    DX: 'DAT', TK: 'Turkish Airlines', AF: 'Air France', LX: 'Swiss', OS: 'Austrian', EW: 'Eurowings', QR: 'Qatar Airways',
    EK: 'Emirates', BT: 'airBaltic', LO: 'LOT', VY: 'Vueling', FI: 'Icelandair', LG: 'Luxair', SN: 'Brussels Airlines' };
  const LISTED = { DY: 'NAS', D8: 'NAS', WF: 'NAS', N0: 'NORSE' };      // Norwegian owns Widerøe since 2024
  async function renderCompanies() {
    let calls = [];
    try { calls = await api(`asset_ship_calls?last_seen=gte.${iso(addDays(new Date(), -14))}&order=last_seen.desc`) || []; } catch (e) { /* ships optional */ }
    const big = (c) => c.ship_class === 'cargo' || c.ship_class === 'tanker';
    const atQuay = new Map();
    for (const c of calls) if (c.present && big(c)) atQuay.set(c.asset_id, (atQuay.get(c.asset_id) || 0) + 1);
    // ── assets and alerts ──
    const box = $('#assetBox'), near = nearestHazard();
    if (!S.assets.length) { box.innerHTML = '<div class="empty">No assets loaded</div>'; }
    else {
      const groups = new Map();
      const sorted = S.assets.slice().sort((a, b) => (a.country !== 'NO') - (b.country !== 'NO') || a.name.localeCompare(b.name, 'nb'));
      for (const a of sorted) { if (!groups.has(a.ticker)) groups.set(a.ticker, []); groups.get(a.ticker).push(a); }
      const hits = S.assets.filter((a) => near.has(a.asset_id)).length;
      $('#assetNote').textContent = `${S.assets.length} assets · ${groups.size} companies · ${hits ? hits + ' with a disaster near' : 'no disaster near any'}`;
      // a company with many assets (Borr's 28 rigs) shows its first six, a disaster near or ships at the quay first; the rest fold
      const CO_SHOW = 6;
      const coRow = (a) => { const h = near.get(a.asset_id);
          return `<button type="button" class="co-a${h ? ' hot' : ''}" data-asset="${esc(a.asset_id)}" data-lon="${a.lon}" data-lat="${a.lat}">` +
            `<span class="g">${KIND_G[a.kind] || '◆'}</span><span class="n">${esc(a.name)}<small>${esc(a.detail || '')}</small></span>` +
            `<span class="r">${h ? `<b class="dn">${esc(HZ_KIND[h.eventtype] || 'Disaster')} · ${fmt(+h.km, 0)} km</b>` : atQuay.get(a.asset_id) ? `<span class="shipb" title="cargo ships or tankers lying at the site now (AIS)">⚓ ${atQuay.get(a.asset_id)}</span>` : `<span class="faint">${esc(a.country || '')}${a.precision === 'town' ? ' · town' : ''}</span>`}</span></button>`; };
      box.innerHTML = [...groups.entries()].sort((x, y) => y[1].length - x[1].length).map(([tk, list]) => {
        const lit = (a) => near.has(a.asset_id) || atQuay.get(a.asset_id);
        const ord = list.filter(lit).concat(list.filter((a) => !lit(a)));
        const n = Math.max(CO_SHOW, list.filter(lit).length), more = ord.slice(n);
        return `<div class="co-g"><div class="co-h"><i style="background:${CO_VAR[tk] || 'var(--text3)'}"></i>${esc(list[0].company)} <span class="faint">${esc(tk)}${list.length > CO_SHOW ? ` · ${list.length}` : ''}</span>${DOSSIER[tk] ? ` <a class="co-d" href="dossier.html?isin=${DOSSIER[tk]}#secPhys">dossier →</a>` : ''}</div>` +
          ord.slice(0, n).map(coRow).join('') +
          (more.length ? `<details class="co-more"><summary>${more.length} more ${more.every((a) => a.kind === more[0].kind) && KIND_N[more[0].kind] ? KIND_N[more[0].kind] : 'assets'}</summary>${more.map(coRow).join('')}</details>` : '') + '</div>';
      }).join('');
      if (S.farms.length) {
        const fb = new Map();
        for (const f of S.farms) { const c = fb.get(f.ticker) || { company: f.company, n: 0, t: 0 }; c.n++; c.t += +((f.ids || {}).mtb_t) || 0; fb.set(f.ticker, c); }
        box.innerHTML += `<div class="co-g"><div class="co-h"><i style="background:#fa8072"></i>Salmon farms <span class="faint">Fiskeridirektoratet</span></div>` +
          [...fb.entries()].sort((x, y) => y[1].n - x[1].n).map(([tk, c]) => `<a class="co-a" href="dossier.html?isin=${DOSSIER[tk] || ''}#secPhys">` +
            `<span class="g">≈</span><span class="n">${esc(c.company)}<small>${fmt(c.n, 0)} sea sites · ${fmt(c.t / 1000, 0)} kt site MTB summed (the sites' biomass limits)</small></span>` +
            `<span class="r"><span class="faint">${esc(tk)} · dossier →</span></span></a>`).join('') + '</div>';
      }
      box.querySelectorAll('button.co-a').forEach((b) => b.addEventListener('click', () => {
        if (GLOBE) { GLOBE.setOverlay('assets', true); GLOBE.focus([+b.dataset.lon, +b.dataset.lat], 14); }
        document.getElementById('globe').scrollIntoView({ behavior: REDUCE ? 'auto' : 'smooth' });
      }));
    }
    // ── natural perils × the insurers who pay (ENEXT worldintel/sources/natperil.py, sql/natperil.sql; T-65) ──
    try {
      const nowIso = new Date().toISOString();
      const [key, warn, ev] = await Promise.all([
        api('natpool_key?order=year.desc,share_pct.desc&limit=200'),
        api(`natperil_warnings?ends=gt.${nowIso}&order=level_n.desc,onset.asc&limit=200`),
        api(`natperil_events?first_seen=gte.${iso(addDays(new Date(), -90))}&order=first_seen.desc&limit=400`)]);
      const yr = key.length ? key[0].year : null, k = key.filter((r) => r.year === yr);
      const owners = (r) => (r.listed || []).map((l) => l.ticker === 'SB1-alliance' ? `SpareBank 1 alliance ${Math.round(l.stake * 100)} %`
        : `${l.ticker}${l.exchange && l.exchange !== 'OSE' ? ' (' + l.exchange + ')' : ''}${l.stake < 1 ? ' ' + Math.round(l.stake * 100) + ' %' : ''}`).join(' · ');
      const top = k.slice(0, 9), rest = k.slice(9).reduce((t, r) => t + +r.share_pct, 0), mx = top.length ? +top[0].share_pct : 1;
      const short = (n) => (n.startsWith('IF ') ? 'If (Sampo)' : n).replace(/ (Forsikring|Skadeforsikring|Forsikringsselskap)?\s*(ASA|AS|NUF|SA|SE)?\s*(\(.*\))?$/, '').replace(/ Forsikring$/, '');
      $('#natKey').innerHTML = !k.length ? '<div class="empty">Pool key not loaded yet</div>' :
        `<div class="faint" style="font-size:10px;margin-bottom:4px">Share of every natural-peril claim in Norway, key of 1 July ${yr}</div>` +
        top.map((r) => `<div class="nat-k${(r.listed || []).length ? '' : ' other'}"><span>${esc(short(r.company))}<small class="faint" style="display:block;font-size:9.5px">${esc(owners(r) || 'not listed')}</small></span>` +
          `<span class="bar"><i style="width:${(100 * r.share_pct / mx).toFixed(1)}%"></i></span><span class="v">${fmt(+r.share_pct, 1)} %</span></div>`).join('') +
        `<div class="nat-k other"><span class="faint">${k.length - top.length} others</span><span class="bar"><i style="width:${(100 * rest / mx).toFixed(1)}%"></i></span><span class="v">${fmt(rest, 1)} %</span></div>`;
      const LV = { yellow: '#e0c341', orange: '#e8833a', red: '#e5484d' };
      const tkPay = new Map();                 // per ticker, its share (Tryg holds two pool codes)
      for (const r of k) for (const l of r.listed || []) tkPay.set(l.ticker, (tkPay.get(l.ticker) || 0) + r.share_pct * l.stake);
      const payLine = [...tkPay.entries()].sort((a, b) => b[1] - a[1]).map(([t, v]) => `<b>${esc(t === 'SB1-alliance' ? 'SpareBank 1' : t)}</b> ${fmt(v, 1)} %`).join(' · ');
      const when = (t) => t ? new Date(t).toLocaleString('en-GB', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', timeZone: 'Europe/Oslo' }) : '—';
      const hi = warn.filter((w) => w.level_n >= 3);
      const evs = [...new Map(ev.map((e) => [e.warning_id, e])).values()];
      $('#natWarn').innerHTML = (!warn.length ? `<div class="empty">No storm, flood, storm-surge, landslide or avalanche warning in force in Norway</div>` :
        '<div style="overflow-x:auto"><table class="air"><tr><th class="l">Level</th><th class="l">Hazard</th><th class="l">Area</th><th>From</th><th>To</th><th class="l">By</th></tr>' +
        warn.slice(0, 14).map((w) => `<tr><td class="l"><i class="nat-lv" style="background:${LV[w.level]}"></i>${esc(w.level)}</td><td class="l">${esc(w.peril)}</td>` +
          `<td class="l">${esc((w.area || '').slice(0, 90))}</td><td>${esc(when(w.onset))}</td><td>${esc(when(w.ends))}</td><td class="l faint">${w.source === 'met' ? 'MET' : 'NVE'}</td></tr>`).join('') + '</table></div>') +
        `<div style="margin-top:8px;font-size:11px">${hi.length ? `<b class="dn">${hi.length} orange or red warning${hi.length === 1 ? '' : 's'} now.</b> ` : ''}Who pays for any of them: ${payLine || '—'}.</div>` +
        `<div class="faint" style="margin-top:6px;font-size:10.5px">Events logged (orange or red, last 90 days): ${evs.length ? evs.slice(0, 8).map((e) => `${esc(when(e.first_seen))} ${esc(e.level)} ${esc(e.peril)}, ${esc((e.area || '').split(':')[0].slice(0, 40))}`).join(' · ') : 'none yet (the log started 19 Dec 2026)'}</div>`;
      $('#natAsof').textContent = `${warn.length} warning${warn.length === 1 ? '' : 's'} in force · ${hi.length} orange/red`;
      $('#natNote').innerHTML = `Every Norwegian building insured against fire is also insured against natural perils (storm, flood, storm surge,
        landslide, avalanche, earthquake), and Norsk Naturskadepool splits every such claim between the insurers by their share of the
        country's fire-insured values on 1 July. So wherever a storm hits, the bill is split the same way: the region decides whether there is
        a loss, the key decides who carries it. Fremtind is owned 65 % by the SpareBank 1 alliance and 35 % by DNB; If belongs to Sampo, Tryg
        is listed in Copenhagen. Warnings from MET Norway (land only: wind, polar low, storm surge, rain and rain-flood, avalanches) and NVE (flood,
        landslide), yellow and up; an orange or red one is logged as an event for each insurer when first seen and pushed, to be graded on the
        insurers' next-day moves like the radar. Snow, icing and forest fire are left out: those claims stay with each insurer, not the pool.
        Key: the pool's published utlikningsgrunnlag.`;
    } catch (e) { $('#natKey').innerHTML = '<div class="empty">Natural-peril data unavailable</div>'; $('#natWarn').innerHTML = ''; }
    // ── ships at the sites (Kystverket AIS, sampled; api.asset_ship_calls) ──
    {
      const shown = calls.filter(big);
      const ident = calls.filter((c) => c.present && c.ship_class === 'unknown').length;
      const rest = calls.filter((c) => c.present && !big(c) && c.ship_class !== 'unknown').length;
      const ago = (t) => { const m = Math.round((Date.now() - Date.parse(t)) / 60000); return m < 60 ? `${m} min ago` : m < 2880 ? `${Math.round(m / 60)} h ago` : new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'Europe/Oslo' }); };
      const rows = shown.slice().sort((a, b) => (b.present - a.present) || (big(b) - big(a)) || a.asset.localeCompare(b.asset)).slice(0, 40);
      $('#shipBox').innerHTML = !rows.length ? '<div class="empty">No cargo ship or tanker seen at a site yet</div>' :
        '<div style="overflow-x:auto"><table class="air"><tr><th class="l">Site</th><th class="l">Ship</th><th class="l">Type</th><th>Arrived</th><th>Last seen</th><th>Hours</th><th class="l">AIS destination</th></tr>' +
        rows.map((c) => `<tr><td class="l"><i class="cod" style="background:${CO_VAR[c.ticker] || 'var(--text3)'}"></i>${esc(c.asset)}</td>` +
          `<td class="l">${esc(c.ship || 'MMSI ' + c.mmsi)}</td>` +
          `<td class="l">${esc(c.ship_class === 'unknown' ? '—' : c.ship_class)}</td><td>${esc(ago(c.first_seen))}</td>` +
          `<td>${c.present ? '<b class="up">now</b>' : esc(ago(c.last_seen))}</td><td>${isNum(+c.hours) ? fmt(+c.hours, 1) : '—'}</td>` +
          `<td class="l faint">${esc(c.destination || '')}</td></tr>`).join('') + '</table></div>';
      const nowBig = calls.filter((c) => c.present && big(c)).length;
      $('#shipAsof2').textContent = `${nowBig} cargo ship${nowBig === 1 ? '' : 's'} or tanker${nowBig === 1 ? '' : 's'} at a site now · 14 days` +
        (ident ? ` · ${ident} more still identifying` : '');
      $('#shipNote').innerHTML = `Kystverket's open AIS, sampled every 15 minutes: commercial ships (class A) lying still within 3 km of a site
        in Norway${rest ? `, plus ${rest} tug${rest === 1 ? '' : 's'}, ferr${rest === 1 ? 'y' : 'ies'} or fishing boat${rest === 1 ? '' : 's'} not listed` : ''}. A ship's name and type
        arrive with its next identity broadcast (every 6 minutes); until then a ship is counted as identifying, not listed. Cargo at a smelter's
        quay is most often alumina, coke or pitch in, or aluminium out; AIS doesn't say which. Started 16 Dec 2026.`;
    }
    // ── alumina into Norway ──
    try {
      const ids = ['tr.no.alumina_imp_total', 'tr.br.alumina_exp_no', 'tr.no.alumina_imp_br', 'tr.no.alu_exp_total'];
      const h = await history(ids, 1100);
      const L = [['tr.no.alumina_imp_total', "Norway's imports, all origins (SSB)", 'var(--s1)'],
        ['tr.br.alumina_exp_no', "Brazil's exports to Norway (Comex Stat)", 'var(--s2)'],
        ['tr.no.alumina_imp_br', "Norway's imports from Brazil (SSB)", 'var(--s3)'],
        ['tr.no.alu_exp_total', "Aluminium out: Norway's exports, HS 7601 (SSB)", 'var(--text1)']];
      if (!(h['tr.no.alu_exp_total'] || []).length) L.pop();
      $('#aluLegend').innerHTML = L.map(([, lab, c]) => `<span><i style="background:${c}"></i>${esc(lab)}</span>`).join('');
      lineChart($('#aluChart'), { aria: 'Alumina into Norway, thousand tonnes a month', yFmt: (v) => fmt(v, 0),
        series: L.map(([id, lab, c]) => ({ key: id, label: lab, color: c, data: h[id] || [] })) });
      const last = (id) => { const d = h[id] || []; return d.length ? d[d.length - 1] : null; };
      const imp = last('tr.no.alumina_imp_total'), br = last('tr.br.alumina_exp_no');
      const yr = (id) => (h[id] || []).slice(-12).reduce((t, p) => t + (isNum(p[1]) ? p[1] : 0), 0);
      $('#aluNote').innerHTML = imp ? `${esc(dLong(imp[0]).replace(/^\d+ /, ''))}: Norway took in <b>${fmt(imp[1], 0)} kt</b>` +
        (br ? `, Brazil shipped <b>${fmt(br[1], 0)} kt</b> to Norway` : '') +
        `; ${fmt(yr('tr.no.alumina_imp_total'), 0)} kt over the last 12 months. About 2 t of alumina make 1 t of aluminium, and Hydro's five
        Norwegian smelters are most of the demand. Checked against Hydro's reports (Q1 2024–Q3 2026): Norway's imports ran at 1.8–2.2 t per
        tonne of Hydro's estimated Norwegian metal, so the level is right, but one ship (about 50 kt) moves a month by a quarter, and the quarterly
        changes don't foretell Hydro's production. Read the 12-month sum, and treat a month far below 150 kt as a question to ask, not an answer.
        Monthly from Statistics Norway and Brazil's Comex Stat.` : '';
      const ax = last('tr.no.alu_exp_total');
      if (ax) $('#aluNote').innerHTML += ` <br><b>Aluminium out.</b> ${esc(dLong(ax[0]).replace(/^\d+ /, ''))}: Norway exported <b>${fmt(ax[1], 0)} kt</b> of
        unwrought primary aluminium; ${fmt(yr('tr.no.alu_exp_total'), 0)} kt over the last 12 months. Does it lead Hydro's quarter? <b>No.</b>
        Tested on 17 quarters (Q3 2022–Q3 2026): exports run at about 1.0× Hydro's estimated Norwegian output, but their quarterly changes
        don't match Hydro's estimated Norwegian output or its reported sales (correlation −0.05 and 0.1; the sign agrees 7 and 9 times
        in 16), and one quarter doesn't foretell the next. Shipments follow stocks and casthouse timing, not the potlines, and Alcoa's
        Lista and Mosjøen ship too. Read it as a 12-month level, like the alumina.`;
    } catch (e) { $('#aluChart').innerHTML = '<div class="empty">Alumina series unavailable</div>'; }
    // ── airlines today ──
    try {
      const since = iso(addDays(new Date(), -14));
      const rows = await api(`airline_day?day=gte.${since}&order=day.asc`);
      const today = new Date().toLocaleDateString('en-CA', { timeZone: 'Europe/Oslo' });
      const days = [...new Set(rows.map((r) => r.day))].sort();
      const by = new Map();
      for (const r of rows) { if (!by.has(r.airline)) by.set(r.airline, new Map()); by.get(r.airline).set(r.day, r); }
      const tday = rows.filter((r) => r.day === today);
      const keep = tday.filter((r) => r.flights >= 10 || LISTED[r.airline]).sort((a, b) =>
        (LISTED[b.airline] ? 1 : 0) - (LISTED[a.airline] ? 1 : 0) || b.flights - a.flights).slice(0, 10);
      const grp = tday.filter((r) => LISTED[r.airline] === 'NAS');
      const sum = (k) => grp.reduce((t, r) => t + (+r[k] || 0), 0);
      const spark = (al) => {
        const m = by.get(al) || new Map();
        return '<svg viewBox="0 0 112 18" width="112" height="18" aria-hidden="true">' + days.slice(-14).map((d, i) => {
          const r = m.get(d), v = r && isNum(+r.on_time_pct) && r.departed ? +r.on_time_pct : null;
          if (v == null) return '';
          const hh = Math.max(1, (v / 100) * 18);
          return `<rect x="${i * 8 + 0.5}" y="${(18 - hh).toFixed(1)}" width="7" height="${hh.toFixed(1)}" rx="1" fill="${v >= 80 ? 'var(--s1)' : v >= 65 ? 'var(--s2)' : 'var(--red)'}"><title>${esc(d)}: ${fmt(v, 0)} % on time</title></rect>`;
        }).join('') + '</svg>';
      };
      const tr = (lab, r, tag) => `<tr><td class="l">${lab}${tag ? ` <span class="tag">${esc(tag)}</span>` : ''}</td><td>${fmt(r.flights, 0)}</td><td>${fmt(r.departed, 0)}</td>` +
        `<td><b>${isNum(+r.on_time_pct) && r.departed ? fmt(+r.on_time_pct, 0) + ' %' : '—'}</b></td><td>${fmt(r.delayed, 0)}</td>` +
        `<td class="${+r.cancelled ? 'dn' : ''}">${fmt(r.cancelled, 0)}</td><td>${isNum(+r.avg_late_min) && r.avg_late_min != null ? fmt(+r.avg_late_min, 0) + ' min' : '—'}</td>`;
      if (!keep.length) $('#airBox').innerHTML = '<div class="empty">No departures recorded yet today</div>';
      else {
        let html = '<div style="overflow-x:auto"><table class="air"><tr><th class="l">Airline</th><th>Flights</th><th>Departed</th><th>On time</th><th>Late</th><th>Cancelled</th><th>Late by, avg</th><th>14 days</th></tr>';
        if (grp.length > 1) html += tr('<b>Norwegian group</b>', { flights: sum('flights'), departed: sum('departed'), delayed: sum('delayed'), cancelled: sum('cancelled'),
          on_time_pct: sum('departed') ? 100 * sum('on_time') / sum('departed') : null, avg_late_min: null }, 'NAS') + '<td></td></tr>';
        for (const r of keep) html += tr(esc(AIRLINE[r.airline] || r.airline) + ` <span class="faint">${esc(r.airline)}</span>`, r, LISTED[r.airline]) + `<td>${spark(r.airline)}</td></tr>`;
        $('#airBox').innerHTML = html + '</table></div>';
      }
      // the fleets right now (adsb.lol, api.fleet_status): flying, on the ground, or silent, and who has been silent for days
      try {
        const fl = await api('fleet_status?select=reg,ticker,operator,type,state,silent_h,near_iata,near_name,near_city,near_country,seen_at') || [];
        if (fl.length) {
          const ops = new Map();
          for (const a of fl) { const o = ops.get(a.operator) || { flying: 0, ground: 0, silent: 0, ticker: a.ticker }; o[a.state] += 1; ops.set(a.operator, o); }
          const quiet = fl.filter((a) => +a.silent_h >= 48).sort((a, b) => +b.silent_h - +a.silent_h);
          const place = (a) => a.near_iata ? `${esc(a.near_city || a.near_name)} (${esc(a.near_iata)}${a.near_country && a.near_country !== 'NO' ? ', ' + esc(a.near_country) : ''})` : 'away from an airport (out of coverage)';
          $('#airBox').insertAdjacentHTML('beforeend', `<div class="fleet"><div class="fl-h">The fleets right now <span class="faint">· adsb.lol</span></div>` +
            [...ops.entries()].map(([op, o]) => `<span class="fl-o"><b>${esc(op)}</b> <span class="tag">${esc(o.ticker)}</span> ${o.flying} flying · ${o.ground} on the ground · ${o.silent} silent</span>`).join('') +
            (quiet.length ? `<div class="fl-q"><b>Silent for two days or more</b> (parked, in maintenance, or held): ` +
              quiet.slice(0, 12).map((a) => `${esc(a.reg)} <span class="faint">${esc(a.type)}</span> ${fmt(+a.silent_h / 24, 0)} d, last near ${place(a)}`).join(' · ') + '</div>'
              : `<div class="fl-q faint">No aircraft silent for two days yet; the watch started on 16 Dec 2026.</div>`) + '</div>');
        }
      } catch (e) { /* the fleet is optional */ }
      // stuck aircraft (api.fleet_stuck): > 48 h at an airport outside the airline's usual network while the fleet flies
      try {
        const st = await api('fleet_stuck?select=reg,ticker,operator,type,state,near_iata,near_name,near_city,near_country,since,hours_there,fleet_seen_6h,stops_since&order=since.asc');
        if (Array.isArray(st)) {
          const young = st.length && st[0].stops_since && (Date.now() - new Date(st[0].stops_since)) < 7 * 864e5;
          $('#airBox').insertAdjacentHTML('beforeend', `<div class="fleet"><div class="fl-h">Stuck aircraft <span class="faint">· > 48 h outside the airline's usual airports while the fleet flies</span></div>` +
            (st.length ? st.map((a) => `<div class="fl-q"><span class="dn">●</span> <b>${esc(a.reg)}</b> <span class="faint">${esc(a.type)}</span> <span class="tag">${esc(a.ticker)}</span> ` +
              `${esc(a.operator)} at <b>${esc(a.near_city || a.near_name)}</b> (${esc(a.near_iata)}, ${esc(a.near_country)}) for ${fmt(+a.hours_there / 24, 1)} days, ${esc(a.state)}</div>`).join('') +
              (young ? '<div class="fl-q faint">The usual network is still being learnt (under a week of stops), so some of these are routine.</div>' : '')
              : '<div class="fl-q faint">None: every aircraft is at an airport its airline uses, or has moved within 48 h.</div>') + '</div>');
        }
      } catch (e) { /* not applied yet */ }
      // the frozen monthly index beside the airline's own traffic report (api.airline_month_grade)
      try {
        const gm = await api('airline_month_grade?carrier=in.(Norwegian,Widerøe)&order=month.desc,carrier.asc&limit=6');
        if (Array.isArray(gm) && gm.length) {
          const pc = (v) => isNum(+v) && v != null ? fmt(+v, 1) + ' %' : '—';
          const er = (v) => isNum(+v) && v != null ? `<span class="${Math.abs(+v) > 3 ? 'dn' : ''}">${+v > 0 ? '+' : ''}${fmt(+v, 1)}</span>` : '<span class="faint">waiting</span>';
          const mname = (m) => new Date(m + 'T12:00:00Z').toLocaleDateString('en-GB', { month: 'short', year: 'numeric' });
          $('#airBox').insertAdjacentHTML('beforeend', `<div class="fleet"><div class="fl-h">Our monthly index, graded <span class="faint">· frozen each morning, against the airline's traffic report</span></div>` +
            '<div style="overflow-x:auto"><table class="air"><tr><th class="l">Month</th><th class="l">Carrier</th><th>Days</th><th>On time, ours</th><th>Reported</th><th>Error, pp</th><th>Regularity, ours</th><th>Reported</th><th>Error, pp</th></tr>' +
            gm.map((r) => `<tr><td class="l">${esc(mname(r.month))}</td><td class="l">${esc(r.carrier)}</td><td>${fmt(r.days, 0)}${r.full_days < r.days ? '<span class="faint">*</span>' : ''}</td>` +
              `<td><b>${pc(r.on_time_pct)}</b></td><td>${pc(r.reported_on_time_pct)}</td><td>${er(r.on_time_err)}</td>` +
              `<td><b>${pc(r.reg_pct)}</b></td><td>${pc(r.reported_reg_pct)}</td><td>${er(r.reg_err)}</td></tr>`).join('') +
            '</table></div><div class="fl-q faint">Norwegian = DY + D8, departures from 16 Norwegian airports only; the airline reports its whole network. ' +
            'Norwegian publishes punctuality and regularity in its monthly traffic report on NewsWeb in the first days of the next month. * a partial first day.</div></div>');
        }
      } catch (e) { /* not applied yet */ }
      const first = days[0];
      $('#airAsof').textContent = `departures from 16 Norwegian airports · today so far`;
      $('#airNote').innerHTML = `On time = departed within 15 minutes of schedule. "Late" includes flights given a new time that haven't left yet.
        Flight data from Avinor, every 30 minutes${first === today ? '; counting started today, so the first day is partial and the 14-day bars fill in from tomorrow' : ''}.
        Norwegian (NAS) owns Widerøe since 2024; Norse Atlantic (NORSE) flies long-haul, mostly from Oslo. Aircraft positions from
        adsb.lol's open ADS-B network; ground receivers don't reach the open ocean, so a long-haul jet is silent for hours mid-Atlantic.`;
    } catch (e) { $('#airBox').innerHTML = '<div class="empty">Flight data unavailable</div>'; }
    $('#coAsof').textContent = 'updated ' + new Date().toLocaleTimeString('en-GB', { timeZone: 'Europe/Oslo', hour: '2-digit', minute: '2-digit' }) + ' Oslo';
  }

  /* ── sanctions ── */
  async function renderSanctions() {
    try {
      const [weekly, progs, ctry, latest, pubs] = await Promise.all([
        api('world_sanctions_weekly?order=week.asc'),
        api('world_sanctions_programs?order=new_365d.desc&limit=10'),
        api('world_sanctions_countries?order=new_365d.desc&limit=14'),
        api('world_sanctions?select=entity_id,name,entity_type,programs,countries,listed_on&removed_on=is.null&order=listed_on.desc,entity_id.desc&limit=60'),
        api('world_sanctions_pubs?order=published_at.desc&limit=1'),
      ]);
      if (pubs && pubs[0]) $('#sancAsof').textContent = 'OFAC publication ' + dLong(pDate(pubs[0].published_at)) + ` · ${fmt(pubs[0].n_entities, 0)} entries`;
      const byWeek = new Map();
      for (const r of weekly || []) byWeek.set(r.week, (byWeek.get(r.week) || 0) + r.designations);
      const start = addDays(new Date(), -730);
      const items = [];
      for (let d = new Date(Date.UTC(start.getUTCFullYear(), start.getUTCMonth(), start.getUTCDate())); d <= new Date(); d = addDays(d, 7)) {
        const mon = addDays(d, -((d.getUTCDay() + 6) % 7));
        const k = iso(mon);
        items.push({ x: mon, value: byWeek.get(k) || 0, label: 'Week of ' + dLong(mon) });
      }
      const seen = new Set(); const uniq = items.filter((i) => (seen.has(+i.x) ? false : seen.add(+i.x)));
      columns($('#sancWeekly'), { items: uniq, color: 'var(--s3)', fmt: (v) => fmt(v, 0), unit: 'designations' });
      hbars($('#sancProgs'), { items: (progs || []).map((p) => ({ label: p.program, value: p.new_365d, sub: `${fmt(p.active, 0)} active` })),
        fmt: (v) => fmt(v, 0), labelW: 128, rowH: 21 });
      hbars($('#sancCountries'), { items: (ctry || []).map((c) => ({ label: (S.docs.get(c.iso2) || {}).name || c.iso2, value: c.new_365d,
        sub: `${fmt(c.active, 0)} active` })), fmt: (v) => fmt(v, 0), labelW: 110, rowH: 20 });
      $('#sancList').innerHTML = (latest || []).map((e) => `<div class="sl-row"><span class="d">${esc(dShort(pDate(e.listed_on)))} ’${esc(String(e.listed_on).slice(2, 4))}</span>
        <span class="n">${esc(e.name)}<small>${esc(e.entity_type || '')}</small></span>
        <span class="p">${esc((e.programs || []).join(', '))}${(e.countries || []).length ? ' · ' + esc(e.countries.join(', ')) : ''}</span></div>`).join('');
    } catch (e) {
      $('#sancList').innerHTML = '<div class="empty">Sanctions data unavailable</div>';
    }
  }

  /* ── Norway ── */
  let ZONE = 'NO1';
  async function renderNorway() {
    const ids = ['pol.no', 'mm.nowa', 'fx.usdnok', 'fx.eurnok', 'fx.i44', 'yc.no.10y', 'der.no_de_10y', 'eq.osebx', 'cmd.brent',
      'nor.salmon', 'res.no', 'pwr.no1', 'pwr.no2'];
    $('#noTiles').innerHTML = ids.map(B).filter(Boolean).map((r) => tile(r, {
      chgKey: r.asset_class === 'policy' ? 'chg_3m' : r.frequency === 'W' ? 'chg_1d' : 'chg_1d',
      chgLab: r.asset_class === 'policy' ? '3M' : r.frequency === 'W' ? 'w/w' : '1D' })).join('');
    try {
      const h = await history(['fx.usdnok', 'cmd.brent', 'der.corr_nok_oil', 'nor.salmon'], 1100);
      const yr = addDays(new Date(), -370);
      const nok = (h['fx.usdnok'] || []).filter((p) => p[0] >= yr), oil = (h['cmd.brent'] || []).filter((p) => p[0] >= yr);
      const n0 = nok.find((p) => isNum(p[1])), o0 = oil.find((p) => isNum(p[1]));
      const nokIdx = n0 ? nok.map((p) => [p[0], n0[1] / p[1] * 100]) : [];
      const oilIdx = o0 ? oil.map((p) => [p[0], p[1] / o0[1] * 100]) : [];
      // two small multiples, each on its own scale: on one shared axis Brent's ±80 % swings flatten
      // the krone's ±5 % into a line; the correlation strip underneath says how tightly they move
      lineChart($('#nokIdx'), { aria: 'Krone vs USD, indexed', margin: { b: 16 },
        series: [{ key: 'nok', label: 'NOK vs USD', color: 'var(--s1)', data: nokIdx, area: true }],
        yFmt: (v) => fmt(v, 0), tipFmt: (se, v) => fmt(v, 1) + ' (100 = a year ago)', hLines: [{ y: 100, color: 'var(--axis)' }] });
      lineChart($('#brentIdx'), { aria: 'Brent, indexed', margin: { b: 16 },
        series: [{ key: 'oil', label: 'Brent', color: 'var(--s2)', data: oilIdx, area: true }],
        yFmt: (v) => fmt(v, 0), tipFmt: (se, v) => fmt(v, 1) + ' (100 = a year ago)', hLines: [{ y: 100, color: 'var(--axis)' }] });
      const cr = (h['der.corr_nok_oil'] || []).filter((p) => p[0] >= yr);
      lineChart($('#nokCorr'), { aria: 'NOK–Brent 60-day correlation', series: [{ key: 'c', label: '60-day correlation NOK vs Brent', color: 'var(--s1)', data: cr, area: true }],
        yFmt: (v) => fmt(v, 1), yDomain: [-1, 1], hLines: [{ y: 0, color: 'var(--axis)' }], tipFmt: (se, v) => sgn(v, 2) });
      const sal = h['nor.salmon'] || [];
      lineChart($('#salmonChart'), { aria: 'Salmon export price', series: [{ key: 's', label: 'NOK/kg', color: 'var(--s1)', data: sal, area: true }],
        yFmt: (v) => fmt(v, 0), tipFmt: (se, v) => 'NOK ' + fmt(v, 2) + '/kg' });
    } catch (e) { /* charts show their own empty state */ }
    buildZoneChips();
    renderPower();
    renderReservoir();
  }
  function buildZoneChips() {
    const box = $('#pwrZones');
    if (box.children.length) return;
    const names = { NO1: 'Oslo', NO2: 'Kristiansand', NO3: 'Trondheim', NO4: 'Tromsø', NO5: 'Bergen' };
    box.innerHTML = Object.keys(names).map((z) => `<button type="button" class="chip" data-z="${z}" title="${names[z]}" aria-pressed="${z === ZONE}">${z}</button>`).join('');
    box.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => {
      ZONE = b.dataset.z; box.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', x === b)); renderPower();
    }));
  }
  async function renderPower() {
    try {
      const today = new Date(); today.setHours(0, 0, 0, 0);
      const rows = await api(`world_power?zone=eq.${ZONE}&ts=gte.${encodeURIComponent(today.toISOString())}&order=ts.asc&select=ts,nok_kwh`);
      const td = new Date().toDateString();
      const items = (rows || []).map((r) => {
        const t = new Date(r.ts);
        const isToday = t.toDateString() === td;
        return { x: t.toLocaleTimeString('en-GB', { hour: '2-digit', timeZone: 'Europe/Oslo' }), value: r.nok_kwh,
          color: isToday ? 'var(--s1)' : 'var(--s2)',
          label: (isToday ? 'Today ' : 'Tomorrow ') + t.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit', timeZone: 'Europe/Oslo' }) };
      });
      columns($('#pwrHourly'), { items, fmt: (v) => fmt(v, 2), unit: 'NOK/kWh' });
      const h = await history(['pwr.' + ZONE.toLowerCase()], 380);
      lineChart($('#pwrDaily'), { aria: 'Daily average power price', series: [{ key: 'p', label: ZONE + ' daily average', color: 'var(--s1)', data: h['pwr.' + ZONE.toLowerCase()] || [], area: true }],
        yFmt: (v) => fmt(v, 2), tipFmt: (se, v) => fmt(v, 3) + ' NOK/kWh' });
      const hl = $('#pwrHourly');
      if (!hl.querySelector('.pwr-note')) {
        const n = document.createElement('div'); n.className = 'note pwr-note';
        n.innerHTML = '<span style="color:var(--s1)">■</span> today · <span style="color:var(--s2)">■</span> tomorrow (day-ahead, published ≈13:00 CET) · NOK/kWh ex. VAT; line = one-year daily average';
        hl.after(n);
      }
    } catch (e) { $('#pwrHourly').innerHTML = '<div class="empty">Power data unavailable</div>'; }
  }
  async function renderReservoir() {
    try {
      const [rows, norm] = await Promise.all([api('world_reservoir?area=eq.NO&order=obs_date.desc&limit=110'), api('world_reservoir_norm?area=eq.NO&order=iso_week.asc')]);
      if (!rows || !rows.length) return;
      const y = rows[0].iso_year;
      const cur = rows.filter((r) => r.iso_year === y).map((r) => [r.iso_week, r.fill_pct]).sort((a, b) => a[0] - b[0]);
      const prev = rows.filter((r) => r.iso_year === y - 1).map((r) => [r.iso_week, r.fill_pct]).sort((a, b) => a[0] - b[0]);
      const med = (norm || []).map((n) => [n.iso_week, n.median_pct]);
      const lo = (norm || []).map((n) => [n.iso_week, n.min_pct]), hi = (norm || []).map((n) => [n.iso_week, n.max_pct]);
      const latest = rows[0];
      const nm = (norm || []).find((n) => n.iso_week === latest.iso_week);
      $('#resAsof').textContent = `week ${latest.iso_week} · ${fmt(latest.fill_pct, 1)}% full` + (nm ? ` · ${sgn(latest.fill_pct - nm.median_pct, 1, ' pp')} vs median` : '');
      $('#resLegend').innerHTML = `<span><i style="background:var(--s1)"></i>${y}</span><span><i style="background:var(--s-muted)"></i>${y - 1}</span><span><i style="background:var(--text3)"></i>median (NVE norm)</span><span><i class="band" style="background:rgba(164,173,191,0.14)"></i>min–max</span>`;
      const el = $('#resChart');
      mount(el, (e) => {
        drawLineChart(e, { aria: 'Reservoir fill', xType: 'num', xScale: 'linear', xDomain: [1, 53],
          xTicks: [[1, 'wk 1'], [13, '13'], [26, '26'], [39, '39'], [52, '52']], xLabel: (w) => 'Week ' + w,
          series: [{ key: 'med', label: 'median', color: 'var(--text3)', data: med, width: 1.2, muted: true },
            { key: 'prev', label: String(y - 1), color: 'var(--s-muted)', data: prev, muted: true, width: 1.4 },
            { key: 'cur', label: String(y), color: 'var(--s1)', data: cur }],
          yFmt: (v) => fmt(v, 0) + '%', tipFmt: (se, v) => fmt(v, 1) + '%', yDomain: [0, 100] });
        // min–max band behind the lines
        const svg = e.querySelector('svg'); if (!svg || !lo.length) return;
        const W = e.clientWidth, H = e.clientHeight || 240, m = { t: 10, r: 12, b: 22, l: 46 };
        const xs = d3.scaleLinear().domain([1, 53]).range([m.l, W - m.r]);
        const ys = d3.scaleLinear().domain([0, 100]).nice(4).range([H - m.b, m.t]);
        const area = d3.area().x((p) => xs(p[0])).y0((p, i) => ys(lo[i][1])).y1((p) => ys(p[1]))(hi);
        const p = document.createElementNS('http://www.w3.org/2000/svg', 'path');
        p.setAttribute('d', area); p.setAttribute('fill', 'rgba(164,173,191,0.12)');
        svg.insertBefore(p, svg.firstChild);
      });
    } catch (e) { $('#resChart').innerHTML = '<div class="empty">Reservoir data unavailable</div>'; }
  }

  /* ═══ GAS TO EUROPE (T-91) ═══════════════════════════════════════════════
     ENEXT source `entsog`: daily physical flows at the six Norwegian entry points ENTSOG publishes (World series gas.no.*,
     mcm/d), api.world_gas_no_month (month to date ÷ 0.795 = all Norway, against Sodir) and api.world_gas_flow_drops (a day
     over 15 % below its 28-day median). The pipelines are drawn from the fields' hubs along their real routes, simplified;
     width = the last gas day's flow. Emden (Norpipe) has no ENTSOG data and is drawn dashed. */
  const GAS_PTS = [
    { id: 'stfergus', name: 'St Fergus', land: 'Scotland', at: [-1.83, 57.57], via: [[2.23, 59.57], [0.4, 58.7]], lab: [-8, -9, 'end'] },
    { id: 'easington', name: 'Easington', land: 'England', at: [0.11, 53.65], via: [[6.95, 62.84], [3.6, 60.9], [1.91, 58.36], [1.25, 56.0]], lab: [-10, 2, 'end'] },
    { id: 'zeebrugge', name: 'Zeebrugge', land: 'Belgium', at: [3.2, 51.33], via: [[4.84, 60.55], [3.0, 59.3], [2.15, 58.25], [2.85, 55.0], [2.95, 52.6]], lab: [11, 5, 'start'] },
    { id: 'dunkerque', name: 'Dunkerque', land: 'France', at: [2.2, 51.03], via: [[2.47, 58.19], [2.25, 55.0], [2.2, 52.4]], lab: [-10, 4, 'end'] },
    { id: 'dornum', name: 'Dornum', land: 'Germany', at: [7.4, 53.67], via: [[5.51, 59.28], [4.3, 57.6], [5.2, 55.6]], lab: [12, 3, 'start'] },
    { id: 'balticpipe', name: 'Baltic Pipe', land: 'Denmark, on to Poland', at: [8.15, 55.65], via: [[4.75, 57.0], [6.0, 56.2]], lab: [12, -6, 'start'] },
  ];
  const GAS_HUBS = [['Nyhamna', 6.95, 62.84, 8, -4], ['Kollsnes', 4.84, 60.55, 9, 3], ['Kårstø', 5.51, 59.28, 9, 3], ['Ekofisk', 3.21, 56.55, 8, 3]];
  let GASLAND = null;
  async function renderGas() {
    const ids = GAS_PTS.map((p) => 'gas.no.' + p.id);
    let h, months, drops;
    try {
      [h, months, drops] = await Promise.all([history(['gas.no.out'].concat(ids), 430),
        api('world_gas_no_month?order=month.desc&limit=16'),
        api(`world_gas_flow_drops?series_id=eq.gas.no.out&obs_date=gte.${iso(addDays(new Date(), -400))}&order=obs_date.asc&select=obs_date,mcm_d,pct_vs_median,maintenance`)]);
    } catch (e) { h = null; }
    const out = (h && h['gas.no.out'] || []).filter((p) => isNum(p[1]));
    if (out.length < 40) { $('#gasPanel').style.display = 'none'; return; }
    const med28 = (pts, i) => { const w = pts.slice(Math.max(0, i - 28), i).map((p) => p[1]).sort((a, b) => a - b); return w.length < 20 ? null : d3.median(w); };
    const last = out[out.length - 1];
    $('#gasAsof').textContent = `physical flows, million Sm³ a day · gas day ${dLong(last[0])}`;

    // the month so far, against the month before and against Sodir's own figure once it is out
    const M = (months || []).slice().sort((a, b) => a.month < b.month ? 1 : -1), m0 = M[0], m1 = M[1];
    const mon = (x) => pDate(x.month).toLocaleDateString('en-GB', { month: 'long', timeZone: 'UTC' });
    const sod = M.find((x) => isNum(x.sodir_mcm_d));
    if (m0) {
      const full = m0.days_in >= m0.days_in_month, d1 = m1 ? (m0.entsog_mcm_d / m1.entsog_mcm_d - 1) * 100 : null;
      $('#gasLead').innerHTML = `${mon(m0)}${full ? '' : ' so far'}: <b>${fmt(m0.entsog_mcm_d, 0)}</b> million Sm³ a day at the six points, about <b>${fmt(m0.est_norway_mcm_d, 0)}</b> for all of Norway` +
        `${isNum(d1) ? `, ${Math.abs(d1) < 1 ? 'level with' : `${fmt(Math.abs(d1), 0)} % ${d1 > 0 ? 'above' : 'below'}`} ${mon(m1)}` : ''}.` +
        (sod ? ` Sodir's own figure for ${mon(sod)}: <b>${fmt(sod.sodir_mcm_d, 0)}</b>, against our ${fmt(sod.est_norway_mcm_d, 0)}.` : ' Sodir publishes the official figure about three weeks after a month ends.');
    }

    const yr = addDays(new Date(), -395), shown = out.filter((p) => p[0] >= yr);
    const medS = out.map((p, i) => [p[0], med28(out, i)]).filter((p) => p[0] >= yr);
    const dropBy = new Map((drops || []).map((d) => [d.obs_date, d]));
    const nUn = (drops || []).filter((d) => !d.maintenance).length;
    lineChart($('#gasChart'), { aria: 'Norwegian gas exports a day, last 13 months',
      series: [{ key: 'm', label: '28-day median', color: 'var(--s-muted)', data: medS, muted: true, width: 1.4 },
        { key: 'o', label: 'six points', color: 'var(--s1)', data: shown }],
      yFmt: (v) => fmt(v, 0), tipFmt: (se, v) => fmt(v, 0) + ' mcm',
      dots: (drops || []).filter((d) => pDate(d.obs_date) >= yr).map((d) => ({ x: pDate(d.obs_date), y: +d.mcm_d, color: 'var(--s2)', hollow: d.maintenance })),
      tipExtra: (x) => { const d = dropBy.get(iso(x)); return d ? `<div class="tr"><b>${sgn(+d.pct_vs_median, 0, ' %')}</b><span>${d.maintenance ? 'a maintenance month' : 'outside the maintenance months'}</span></div>` : ''; } });

    const now = GAS_PTS.map((p) => {
      const s = (h['gas.no.' + p.id] || []).filter((x) => isNum(x[1])), n = s.length - 1;
      return Object.assign({ v: n >= 0 ? s[n][1] : null, d: n >= 0 ? s[n][0] : null, med: n >= 0 ? med28(s, n) : null }, p);
    });
    const max = d3.max(now, (p) => p.v) || 1, sum = d3.sum(now, (p) => p.v || 0) || 1;
    $('#gasTbl').innerHTML = `<table><thead><tr><th>Landing point</th><th>mcm a day</th><th>vs 28-day median</th><th>share</th><th></th></tr></thead><tbody>` +
      now.slice().sort((a, b) => (b.v || 0) - (a.v || 0)).map((p) => `<tr data-p="${p.id}"><td>${esc(p.name)}<small>${esc(p.land)}</small></td><td>${fmt(p.v, 1)}</td>` +
        `<td class="${isNum(p.med) && p.med > 1 ? cls(p.v / p.med - 1) : 'flat'}">${isNum(p.med) && p.med > 1 ? sgn((p.v / p.med - 1) * 100, 0, ' %') : '—'}</td><td>${fmt((p.v || 0) / sum * 100, 0)} %</td>` +
        `<td><span class="bar"><i style="width:${((p.v || 0) / max * 100).toFixed(1)}%"></i></span></td></tr>`).join('') + '</tbody></table>';
    $('#gasNote').innerHTML = `ENTSOG publishes each gas day the next morning, about three weeks before Sodir's month. These six points carry a steady 79.5 % of Norway's sales gas; Emden (Norpipe) has no data there and is drawn dashed. ` +
      `${(drops || []).length} days in the last 13 months fell more than 15 % below their 28-day median, ${nUn} of them outside the maintenance months (May–June, August–September). The energy models use these flows for the months Sodir hasn't published.`;

    try { if (!GASLAND) { const t = await (await fetch(ATLAS + 'land-50m.json')).json(); GASLAND = topojson.feature(t, t.objects.land); } } catch (e) { GASLAND = null; }
    mount($('#gasMap'), (el) => drawGasMap(el, now));
    const hl = (id, on) => { const g = $(`#gasMap g[data-p="${id}"]`); if (g) g.classList.toggle('hl', on); };
    $$('#gasTbl tr[data-p]').forEach((tr) => { tr.addEventListener('pointerenter', () => hl(tr.dataset.p, true)); tr.addEventListener('pointerleave', () => hl(tr.dataset.p, false)); });
  }
  function drawGasMap(el, now) {
    const W = Math.max(280, el.clientWidth), H = Math.round(Math.min(520, Math.max(380, W * 1.02)));
    const box = { type: 'MultiPoint', coordinates: [[-4.6, 49.9], [13.6, 49.9], [-2.2, 63.3], [10.6, 63.3]] };
    const pr = d3.geoConicConformal().rotate([-4.5, 0]).parallels([52, 62]).fitExtent([[0, 0], [W, H]], box).clipExtent([[-20, -20], [W + 20, H + 20]]);
    const path = d3.geoPath(pr), curve = d3.line().curve(d3.curveCatmullRom.alpha(0.6));
    const wOf = (v) => Math.max(1.2, (v || 0) * 0.085);
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Gas pipelines from Norway to six landing points, width by flow">`;
    if (GASLAND) s += `<path class="land" d="${path(GASLAND)}"/>`;
    const emden = [[3.21, 56.55], [4.6, 55.2], [6.4, 54.0], [7.1, 53.35]].map((c) => pr(c));
    s += `<path class="none" d="${curve(emden)}"><title>Norpipe to Emden: ENTSOG has no data</title></path>`;
    const poland = [[8.15, 55.65], [10.2, 55.4], [12.2, 55.2], [15.0, 54.15]].map((c) => pr(c));
    s += `<path class="none" d="${curve(poland)}"><title>Baltic Pipe onward to Poland</title></path>`;
    for (const p of now) {
      const d = curve(p.via.concat([p.at]).map((c) => pr(c))), w = wOf(p.v);
      s += `<g class="pt" data-p="${p.id}"><title>${esc(p.name)}: ${fmt(p.v, 1)} mcm a day</title><path class="pipe" d="${d}" stroke-width="${w.toFixed(1)}"/>`;
      if (p.v > 1) s += `<path class="run" d="${d}" stroke-width="${Math.min(3.4, Math.max(1.4, w * 0.4)).toFixed(1)}"/>`;
      s += '</g>';
    }
    for (const [n, lo, la, dx, dy] of GAS_HUBS) { const [x, y] = pr([lo, la]); s += `<circle cx="${x}" cy="${y}" r="2.6" fill="var(--text3)"/><text class="hub" x="${x + dx}" y="${y + dy}">${esc(n)}</text>`; }
    for (const p of now) {
      const [x, y] = pr(p.at), [dx, dy, an] = p.lab;
      s += `<circle cx="${x}" cy="${y}" r="4.5" fill="var(--s1)" stroke="#0a0f18" stroke-width="2"/>` +
        `<text class="pv" x="${x + dx}" y="${y + dy}" text-anchor="${an}">${fmt(p.v, 0)}</text><text class="pn" x="${x + dx}" y="${y + dy + 13}" text-anchor="${an}">${esc(p.name)}</text>`;
    }
    const [ex, ey] = pr([7.1, 53.35]);
    s += `<text class="hub" x="${ex + 6}" y="${ey + 24}">Emden: no data</text></svg>`;
    el.innerHTML = s;
  }

  /* ── health ── */
  // shared rule (assets/intel.js): late after ~2 missed cycles, stale past stale_after_min, failing
  function healthState(x, now) { return INTEL.sourceHealth(x, now).state; }
  const ORDER = ['yahoo', 'deribit', 'treasury', 'treasury_real', 'bundesbank', 'boe', 'mof', 'norgesbank', 'riksbank', 'boc', 'ecb', 'rba',
    'fred', 'bis', 'power', 'nve', 'ssb', 'gdacs', 'portwatch', 'gdelt', 'ofac', 'imf', 'countries', 'analytics'];
  function renderHealth() {
    const now = Date.now();
    const rows = S.health.slice().sort((a, b) => ORDER.indexOf(a.source) - ORDER.indexOf(b.source));
    const cad = (m) => (m >= 1440 ? Math.round(m / 1440) + ' d' : m >= 60 ? Math.round(m / 60) + ' h' : m + ' min');
    $('#healthAsof').textContent = S.lastRun ? `last run ${ago(S.lastRun.finished_at || S.lastRun.started_at)}` : '';
    $('#healthTable').innerHTML = `<thead><tr><th>Source</th><th>Status</th><th>Last success</th><th>Newest data</th><th>Cadence</th><th class="r">Rows</th><th class="r">Time</th><th>Notes</th></tr></thead><tbody>` +
      rows.map((x) => {
        const st = healthState(x, now);
        return `<tr><td class="src">${esc(x.label || x.source)}<small>${esc(x.provider || '')}</small></td>
          <td><span class="led ${st}"></span>${esc(x.last_status || '—')}${x.consecutive_failures ? ` <span class="faint">×${x.consecutive_failures}</span>` : ''}${st !== 'ok' ? `<div class="err">${esc(INTEL.sourceHealth(x, now).why)}</div>` : ''}</td>
          <td>${esc(ago(x.last_success))}</td><td>${esc(x.latest_data ? dLong(pDate(x.latest_data)) : '—')}</td>
          <td>${esc(cad(x.cadence_min || 0))}</td><td class="r">${fmt(x.last_rows, 0)}</td><td class="r">${isNum(x.last_duration_ms) ? fmt(x.last_duration_ms / 1000, 1) + 's' : '—'}</td>
          <td>${x.last_error && st !== 'ok' ? `<div class="err">${esc(x.last_error)}</div>` : ''}<span class="faint">${esc(x.notes || '')}</span></td></tr>`;
      }).join('') + '</tbody>';
  }

  /* ── globe markers from state ── */
  function beaconData() {
    const out = [];
    const now = new Date();
    for (const r of S.boardList) {
      const m = r.series_meta || {};
      if (!(r.tags || []).includes('beacon') || !isNum(m.lat)) continue;
      let open = false, local = '';
      try {
        const parts = new Intl.DateTimeFormat('en-GB', { timeZone: m.tz, weekday: 'short', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(now);
        const g = (t) => (parts.find((p) => p.type === t) || {}).value;
        const wd = g('weekday'), hm = +g('hour') * 60 + +g('minute');
        const [a, b] = (m.hours || '09:00-17:00').split('-').map((s) => +s.slice(0, 2) * 60 + +s.slice(3, 5));
        open = !['Sat', 'Sun'].includes(wd) && hm >= a && hm < b;
        local = `${g('hour')}:${g('minute')} local`;
      } catch (e) { /* unknown tz */ }
      out.push({ city: m.city, lat: m.lat, lon: m.lon, name: r.name, chg: r.chg_1d, z: r.z_1d, chgTxt: chg(r, r.chg_1d),
        last: lvl(r), m1: chg(r, r.chg_1m), ytd: chg(r, r.chg_ytd), open, local });
    }
    return out;
  }
  function refreshGlobeMarkers() {
    if (!GLOBE) return;
    const hots = S.hot.filter((h) => (isNum(h.spike) && h.spike >= 1.6) || h.rank <= 6).map((h) => {
      const d = S.docs.get(h.iso2);
      const f = d && FEATS.find((x) => docForFeature(x) === d);
      return { c: f ? f.c : null, spike: h.spike };
    }).filter((h) => h.c);
    GLOBE.setMarkers({ chokes: S.choke, hazards: S.hazards, beacons: beaconData(), hots, assets: assetMarkers(), ships: S.ships, planes: S.planes, farms: S.farms, quakes: S.quakes, wells: S.wells, fleet: S.fleet || [] });
  }

  /* ═══ LOAD & REFRESH ═════════════════════════════════════════════════════ */
  async function loadCore() {
    const since = iso(addDays(new Date(), -7));
    const res = await Promise.allSettled([
      api('world_board?select=series_id,name,short,asset_class,region,country,unit,chg_mode,frequency,decimals,sort_key,tags,source,series_meta,last_date,last,chg_1d,chg_1w,chg_1m,chg_3m,chg_ytd,chg_1y,z_1d,vol_ann,hi_52w,lo_52w,pct_52w,pctile_5y,ma50,ma200,spark,spark_start,age_days,stale,meta&order=sort_key.asc'),
      api(`world_brief?brief_date=gte.${since}&order=brief_date.desc,rank.asc`),
      api('world_regime?select=obs_date,score,label&order=obs_date.desc&limit=520'),
      api('world_regime?order=obs_date.desc&limit=1'),
      api('world_country_snapshot?select=iso2,data'),
      api('world_hotspots?order=rank.asc'),
      api('world_chokepoint_snapshot?order=ref_vessels.desc.nullslast'),
      api('world_hazards?is_current=is.true&order=alert_score.desc.nullslast&limit=40'),
      api('world_source_health'),
      api('world_runs?select=started_at,finished_at,status&order=run_id.desc&limit=1'),
      api('company_assets?active=is.true&kind=not.in.(farm,hatchery)&order=ticker,asset_id'),
      api('asset_hazards?order=km.asc'),
      api('ships_now?select=mmsi,lat,lon,sog,cog,name,ship_class,destination,at'),
      api('fleet_status?state=eq.flying&select=reg,operator,ticker,type,callsign,lat,lon,alt_ft,gs_kt,track'),
      S.farms.length ? Promise.resolve(S.farms) : api('company_assets?active=is.true&kind=eq.farm&select=asset_id,ticker,company,name,lat,lon,ids'),
    ]);
    const ok = (i) => (res[i].status === 'fulfilled' ? res[i].value : null);
    api(`quakes?at=gte.${iso(addDays(new Date(), -7))}&select=at,mag,depth_km,lat,lon,place,url`).then((r) => { S.quakes = r || []; if (GLOBE) GLOBE.setMarkers({ quakes: S.quakes }); }).catch(() => {});
    api('wells?completion=is.null&lat=not.is.null&select=well,prospect,operator,entry,lat,lon,owners,url').then((r) => { S.wells = r || []; if (GLOBE) GLOBE.setMarkers({ wells: S.wells }); }).catch(() => {});
    if (!S.fleetAt || Date.now() - S.fleetAt > 36e5) { S.fleetAt = Date.now(); setTimeout(() => api('fleet_last?select=ticker,isin,company,upto,id,ship,port,lat,lon,a,b,here,way&order=port').then(fleets).catch(() => {}), 1500); }
    if (ok(0)) { S.boardList = ok(0); S.board = new Map(S.boardList.map((r) => [r.series_id, r])); }
    if (ok(1)) S.brief = ok(1);
    if (ok(2)) S.regime = ok(2);
    if (ok(3)) S.regimeNow = ok(3)[0] || null;
    if (ok(4)) {
      S.docs = new Map(ok(4).map((r) => [r.iso2, r.data]));
      S.docsByNum = new Map();
      for (const d of S.docs.values()) if (d.num) S.docsByNum.set(String(+d.num), d);
      // world-atlas ids are zero-padded strings ("004"); index both spellings
      for (const d of S.docs.values()) if (d.num) S.docsByNum.set(d.num, d);
    }
    if (ok(5)) S.hot = ok(5);
    if (ok(6)) S.choke = ok(6);
    if (ok(7)) S.hazards = ok(7);
    if (ok(8)) S.health = ok(8);
    if (ok(9)) S.lastRun = ok(9)[0] || null;
    if (ok(10)) S.assets = ok(10);
    if (ok(11)) S.assetHaz = ok(11);
    if (ok(12)) S.ships = ok(12);
    if (ok(13)) S.planes = ok(13);
    if (ok(14)) S.farms = ok(14);
    const failed = res.filter((r) => r.status === 'rejected').length;
    if (failed === res.length) throw new Error('API unreachable');
  }
  // the fleets worldwide: three inks for nine companies (tankers as in the ship layer, car carriers, the rest), and each ship's place in the bunch round its port
  const FLEET_KIND = { tank: 'tankers', car: 'car carriers', dry: 'containers and bulk' }, FLEET_OF = { FRO: 'tank', HAFNI: 'tank', OET: 'tank', ODF: 'tank', SNI: 'tank', HAUTO: 'car', WAWI: 'car', MPCC: 'dry', CMBTO: 'dry' };
  const FLEET_INK = { tank: 'rgba(245,166,35,0.95)', car: 'rgba(196,160,255,0.95)', dry: 'rgba(126,210,250,0.95)' };
  function fleets(rows) {
    const seen = new Map(), L = (rows || []).filter((f) => isNum(f.lat) && isNum(f.lon)).sort((a, b) => (b.here - a.here) || (a.ticker < b.ticker ? -1 : 1));
    S.fleet = L.map((f) => { const k = f.port + Math.round(f.lat) + '/' + Math.round(f.lon), g = seen.get(k) || { n: 0, c: [f.lon, f.lat] }; const kind = FLEET_OF[f.ticker] || 'dry', o = Object.assign({}, f, { kind, ink: FLEET_INK[kind], n: g.n, c: g.c }); g.n++; seen.set(k, g); return o; });
    if (GLOBE) GLOBE.setMarkers({ fleet: S.fleet });
  }

  async function loadGeoGlobal() {
    try { S.geoGlobal = await api('world_tension_global?order=obs_date.desc&limit=181'); } catch (e) { S.geoGlobal = []; }
  }

  function renderAll() {
    renderHeader(); renderTape(); renderBrief(); renderRegime(); renderMatrix();
    renderPolicy(); renderFx(); renderCommodities(); renderShipping(); renderHazards(); renderHealth();
    applyLayer(); refreshGlobeMarkers();
    if (CT.open) renderCountryTable();
  }

  // deferred sections: fetch/draw when they approach the viewport
  function lazy(id, fn) {
    const el = document.getElementById(id);
    if (!el) return;
    if (!('IntersectionObserver' in window)) { fn(); return; }
    const io = new IntersectionObserver((es) => { if (es.some((e) => e.isIntersecting)) { io.disconnect(); fn(); } }, { rootMargin: '600px 0px' });
    io.observe(el);
  }

  function scrollSpy() {
    const links = $$('#rail a');
    const map = new Map(links.map((a) => [a.getAttribute('href').slice(1), a]));
    if (!('IntersectionObserver' in window)) return;
    const vis = new Map();
    const io = new IntersectionObserver((es) => {
      for (const e of es) vis.set(e.target.id, e.isIntersecting ? e.intersectionRatio : 0);
      let best = null, br = 0;
      for (const [id, r] of vis) if (r > br) { br = r; best = id; }
      links.forEach((a) => a.classList.toggle('on', a.getAttribute('href') === '#' + best));
    }, { threshold: [0, 0.15, 0.4, 0.7], rootMargin: '-40px 0px -40% 0px' });
    for (const id of map.keys()) { const s = document.getElementById(id); if (s) io.observe(s); }
  }

  async function init() {
    if (!window.d3) {           // d3 is loaded with defer before this file; if the CDN failed, say so
      $('#globeStatus').textContent = 'Chart libraries could not load';
      return;
    }
    buildMatrixControls();
    // the first screen: what has been seen, beside the globe, which flies to each case in turn (assets/watch.js); the cards stand on their own if the map can't load
    initGlobe().catch((e) => console.error('globe', e)).then(() => { if (window.Watch) Watch.tour({ feed: $('#caseFeed'), hero: $('#globe'), globe: () => GLOBE, still: REDUCE }); });
    scrollSpy();
    $('#briefDay').addEventListener('change', (e) => renderBrief(e.target.value));
    $('#drawerX').addEventListener('click', closeDrawer);
    $('#scrim').addEventListener('click', closeDrawer);
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeDrawer(); });
    $('#ctableBtn').addEventListener('click', () => {
      CT.open = !CT.open;
      $('#ctable').classList.toggle('open', CT.open);
      $('#ctableBtn').setAttribute('aria-expanded', CT.open);
      if (CT.open) renderCountryTable();
    });
    try {
      await loadCore();
    } catch (e) {
      $('#pillHealthT').textContent = 'API unreachable';
      $('#pillHealth').className = 'meta-pill bad';
      $('#briefGrid').innerHTML = '<div class="empty" style="grid-column:1/-1">Could not reach api.slensvik.com — retrying shortly.</div>';
      setTimeout(init2, 30000);
      return;
    }
    renderAll();
    lazy('rates', renderRates);
    lazy('geopolitics', async () => { await loadGeoGlobal(); renderGeo(); });
    lazy('sanctions', renderSanctions);
    lazy('norway', renderNorway);
    lazy('shipping', renderTankers);
    lazy('companies', async () => { const n = window.Watch ? await Watch.board($('#caseBoard')) : 0; if (window.Watch) Watch.record($('#caseRecord')); });
    { const d = $('#under'); if (d) d.addEventListener('toggle', () => { if (d.open) openUnder(); }); }
    lazy('norway', renderSalmonCard);
    lazy('gasPanel', renderGas);
    lazy('headlines', renderHeadlines);
    // live refresh: the pipeline runs every 15 min — re-read every 5 while visible, and at once when a
    // backgrounded tab comes back (it used to wait for the next tick, showing hours-old data meanwhile)
    let lastLoad = Date.now();
    const refresh = async () => {
      try { await loadCore(); lastLoad = Date.now(); renderAll(); if (S.geoGlobal.length) renderGeo(); } catch (e) { /* keep last frame */ }
    };
    setInterval(() => { if (!document.hidden) refresh(); }, 5 * 60 * 1000);
    document.addEventListener('visibilitychange', () => { if (!document.hidden && Date.now() - lastLoad > 60 * 1000) refresh(); });
    window.addEventListener('pageshow', (e) => { if (e.persisted) refresh(); });
    // keep "… ago" and the health states honest between data refreshes
    setInterval(() => { if (!document.hidden) { renderHeader(); renderHealth(); } }, 60 * 1000);
  }
  async function init2() { try { await loadCore(); renderAll(); } catch (e) { setTimeout(init2, 60000); } }

  /* ═══ HEADLINES (T-69) ═══════════════════════════════════════════════════
     api.world_headlines: Wikipedia's Current events (CC BY-SA 4.0) + macro Google News headlines. The strip shows the
     newest pick set (DeepSeek's market-relevant items, chosen just before each What-changed brief); before the first
     pick, the latest Wikipedia items in the market-facing sections. */
  const WIKI_DAY = (d) => {
    const t = new Date(d + 'T00:00:00Z');
    return 'https://en.wikipedia.org/wiki/Portal:Current_events/' + t.getUTCFullYear() + '_' +
      t.toLocaleString('en-US', { month: 'long', timeZone: 'UTC' }) + '_' + t.getUTCDate();
  };
  const hlUrl = (u) => (/^https?:\/\//i.test(u || '') ? u : null);
  async function renderHeadlines() {
    const el = $('#hlStrip');
    if (!el) return;
    const cols = 'source,event_date,category,topic,text,url,outlet,published_at,pick_at,pick_rank,pick_note';
    let rows = [], picked = false;
    try {
      const p = await api(`world_headlines?select=${cols}&pick_at=not.is.null&order=pick_at.desc,pick_rank.asc&limit=24`);
      if (p.length) { picked = true; rows = p.filter((r) => r.pick_at === p[0].pick_at); }
      else {
        const cats = encodeURIComponent('("Business and economy","Armed conflicts and attacks","International relations","Disasters and accidents","Politics and elections")');
        rows = await api(`world_headlines?select=${cols}&source=eq.wikipedia&category=in.${cats}&order=event_date.desc,first_seen.desc&limit=10`);
      }
    } catch (e) {
      el.innerHTML = '<div class="empty">Headlines start with the next brief.</div>';
      return;
    }
    if (!rows.length) { el.innerHTML = '<div class="empty">No headlines yet.</div>'; return; }
    const when = picked ? new Date(rows[0].pick_at) : null;
    $('#hlAsof').textContent = picked
      ? 'Picked for the brief of ' + when.toLocaleString('en-GB', { weekday: 'short', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', timeZone: 'Europe/Oslo' }) + ' Oslo'
      : 'Latest items, not yet picked for a brief';
    el.innerHTML = rows.map((r) => {
      const wiki = r.source === 'wikipedia';
      const url = hlUrl(r.url);
      const note = r.pick_note ? r.pick_note.split(':')[0] : (r.category || '');
      const from = wiki ? `${r.outlet ? esc(r.outlet) + ' · ' : ''}<a href="${esc(WIKI_DAY(r.event_date))}" target="_blank" rel="noopener">Wikipedia ${esc(r.event_date.slice(5))}</a>`
                        : esc(r.outlet || 'Google News');
      return `<article class="hl"><div class="hl-meta"><b>${esc(note)}</b><span>${from}</span></div>` +
        `<p class="hl-t">${url ? `<a href="${esc(url)}" target="_blank" rel="noopener">${esc(r.text)}</a>` : esc(r.text)}</p>` +
        (r.topic ? `<div class="hl-topic">${esc(r.topic)}</div>` : '') + '</article>';
    }).join('');
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
