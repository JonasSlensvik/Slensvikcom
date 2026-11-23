/* ═══ LEARN-KIT — shared toolkit for slensvik.com/learn pages ════════════════════════════════════════════════
   Pure maths (no DOM) first, so the numbers can be unit-tested headless with JavaScriptCore; DOM and d3 helpers after.

   LK.normCdf(x)        Φ(x), West (2005) / Hart double-precision algorithm (|error| < 1e-14)
   LK.normInv(p)        Φ⁻¹(p), Acklam + one Halley step on LK.normCdf (≈ full double precision)
   LK.rng(seed)         mulberry32 → uniform (0,1); LK.randn(rng) standard normal (Box–Muller)
   LK.percentile(a, p)  Excel PERCENTILE / PERCENTILE.INC (linear between order statistics), a sorted ascending
   LK.ols(x, y)         simple regression {a, b, r2, n, sxx, sxy, sse, xbar, ybar}
   LK.fmt.*             number formatting (thin spaces as thousands separators, minus signs)
   DOM side: LK.$ / LK.el / LK.tip (one shared tooltip) / LK.axis (styled d3 axes) / LK.responsive (re-render on
   resize) / LK.onVisible (lazy init) / LK.rail (scrollspy) / LK.sky (starfield + network-constellation hero canvas).
   ═══════════════════════════════════════════════════════════════════════════════════════════════════════════ */
(function (root) {
  'use strict';
  const LK = {};

  // ── maths ────────────────────────────────────────────────────────────────────────────────────────────────
  LK.normCdf = function (x) {
    const z = Math.abs(x);
    let c;
    if (z > 37) c = 0;
    else {
      const e = Math.exp(-z * z / 2);
      if (z < 7.07106781186547) {
        let n = 3.52624965998911e-2 * z + 0.700383064443688;
        n = n * z + 6.37396220353165; n = n * z + 33.912866078383; n = n * z + 112.079291497871;
        n = n * z + 221.213596169931; n = n * z + 220.206867912376;
        let d = 8.83883476483184e-2 * z + 1.75566716318264;
        d = d * z + 16.064177579207; d = d * z + 86.7807322029461; d = d * z + 296.564248779674;
        d = d * z + 637.333633378831; d = d * z + 793.826512519948; d = d * z + 440.413735824752;
        c = e * n / d;
      } else {
        let b = z + 0.65;
        b = z + 4 / b; b = z + 3 / b; b = z + 2 / b; b = z + 1 / b;
        c = e / b / 2.506628274631;
      }
    }
    return x > 0 ? 1 - c : c;
  };
  const A = [-3.969683028665376e1, 2.209460984245205e2, -2.759285104469687e2, 1.38357751867269e2, -3.066479806614716e1, 2.506628277459239];
  const B = [-5.447609879822406e1, 1.615858368580409e2, -1.556989798598866e2, 6.680131188771972e1, -1.328068155288572e1];
  const C = [-7.784894002430293e-3, -3.223964580411365e-1, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783];
  const D = [7.784695709041462e-3, 3.224671290700398e-1, 2.445134137142996, 3.754408661907416];
  LK.normInv = function (p) {
    if (!(p > 0 && p < 1)) return p <= 0 ? -Infinity : Infinity;
    let x, q, r;
    if (p < 0.02425) {
      q = Math.sqrt(-2 * Math.log(p));
      x = (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5]) / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1);
    } else if (p <= 0.97575) {
      q = p - 0.5; r = q * q;
      x = (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q /
          (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1);
    } else {
      q = Math.sqrt(-2 * Math.log(1 - p));
      x = -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5]) / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1);
    }
    const e = LK.normCdf(x) - p;                       // one Halley step: Acklam's 1e-9 → machine precision
    const u = e * 2.5066282746310002 * Math.exp(x * x / 2);
    return x - u / (1 + x * u / 2);
  };
  LK.rng = function (seed) {
    let a = (seed >>> 0) || 1;
    return function () {
      a = (a + 0x6D2B79F5) >>> 0;
      let t = Math.imul(a ^ (a >>> 15), 1 | a);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      const u = ((t ^ (t >>> 14)) >>> 0) / 4294967296;
      return u === 0 ? 1e-12 : u;
    };
  };
  LK.randn = function (rng) {
    const u = rng(), v = rng();
    return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
  };
  LK.percentile = function (sorted, p) {
    const n = sorted.length;
    if (!n) return NaN;
    const h = (n - 1) * p, lo = Math.floor(h), hi = Math.min(n - 1, lo + 1);
    return sorted[lo] + (h - lo) * (sorted[hi] - sorted[lo]);
  };
  LK.mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
  LK.sd = function (a) {
    const m = LK.mean(a);
    return Math.sqrt(a.reduce((s, v) => s + (v - m) * (v - m), 0) / (a.length - 1));
  };
  LK.ols = function (x, y) {
    const n = x.length;
    let xb = 0, yb = 0;
    for (let i = 0; i < n; i++) { xb += x[i]; yb += y[i]; }
    xb /= n; yb /= n;
    let sxx = 0, sxy = 0, syy = 0;
    for (let i = 0; i < n; i++) { const dx = x[i] - xb, dy = y[i] - yb; sxx += dx * dx; sxy += dx * dy; syy += dy * dy; }
    const b = sxy / sxx, a = yb - b * xb;
    const sse = Math.max(0, syy - b * sxy);
    return { a, b, n, xbar: xb, ybar: yb, sxx, sxy, syy, sse, r2: syy > 0 ? 1 - sse / syy : 0 };
  };
  LK.clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  // a time-based reveal schedule, independent of the frame rate: `slow` items one by one over `slowSec`,
  // then an exponential sprint to n over `fastSec`. Returns how many items should be visible t seconds in.
  LK.schedule = function (n, { slow = 15, slowSec = 1.5, fastSec = 5, k = 5 } = {}) {
    slow = Math.min(slow, n);
    return (t) => {
      if (t <= slowSec) return Math.min(slow, Math.floor(t / slowSec * slow));
      const u = Math.min(1, (t - slowSec) / fastSec);
      return Math.min(n, slow + Math.round((n - slow) * (Math.exp(k * u) - 1) / (Math.exp(k) - 1)));
    };
  };
  LK.lerp = (a, b, t) => a + (b - a) * t;

  // ── formatting ───────────────────────────────────────────────────────────────────────────────────────────
  const THIN = '\u202F';                   // narrow no-break space: grouped numbers never wrap
  function group(s) { return s.replace(/\B(?=(\d{3})+(?!\d))/g, THIN); }
  LK.fmt = {
    num(v, d = 0) {
      if (v == null || !isFinite(v)) return '–';
      const s = Math.abs(v).toFixed(d), [i, f] = s.split('.');
      return (v < 0 && +s !== 0 ? '−' : '') + group(i) + (f ? '.' + f : '');
    },
    pct(v, d = 1) { return v == null || !isFinite(v) ? '–' : LK.fmt.num(v * 100, d) + '%'; },
    signed(v, d = 1) { return v == null || !isFinite(v) ? '–' : (v > 0 ? '+' : '') + LK.fmt.num(v, d); },
    spct(v, d = 1) { return v == null || !isFinite(v) ? '–' : (v > 0 ? '+' : '') + LK.fmt.pct(v, d); },
    bn(vMillions, d = 1) { return LK.fmt.num(vMillions / 1000, d) + ' bn'; },
    compact(vMillions) {           // millions in, "NOK 59.5 bn" style magnitude out
      const a = Math.abs(vMillions);
      if (a >= 1e6) return LK.fmt.num(vMillions / 1e6, 2) + ' tn';
      if (a >= 1000) return LK.fmt.num(vMillions / 1000, a >= 1e5 ? 0 : 1) + ' bn';
      return LK.fmt.num(vMillions, 0) + ' m';
    },
  };

  // ── DOM helpers (skipped when there is no document: the maths above stays testable in JavaScriptCore) ──────
  if (typeof document !== 'undefined') {
    LK.$ = (s, r = document) => r.querySelector(s);
    LK.$$ = (s, r = document) => Array.from(r.querySelectorAll(s));
    LK.el = function (tag, attrs, ...kids) {
      const e = document.createElement(tag);
      if (attrs) for (const [k, v] of Object.entries(attrs)) {
        if (v == null || v === false) continue;
        if (k === 'class') e.className = v;
        else if (k === 'text') e.textContent = v;
        else if (k === 'style' && typeof v === 'object') {
          for (const [sk, sv] of Object.entries(v)) sk.startsWith('--') ? e.style.setProperty(sk, sv) : (e.style[sk] = sv);
        }
        else if (k.startsWith('on') && typeof v === 'function') e.addEventListener(k.slice(2), v);
        else e.setAttribute(k, v === true ? '' : v);
      }
      for (const k of kids.flat()) if (k != null && k !== false) e.append(k.nodeType ? k : document.createTextNode(String(k)));
      return e;
    };
    LK.reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    // one tooltip for the whole page; rows = [{key colour, value, label}] built with textContent only
    LK.tip = (function () {
      let box = null;
      function ensure() {
        if (!box) { box = LK.el('div', { class: 'lk-tip', role: 'tooltip' }); document.body.append(box); }
        return box;
      }
      return {
        show(ev, title, rows, note) {
          const b = ensure();
          b.replaceChildren();
          if (title) b.append(LK.el('div', { class: 'lk-tip-t', text: title }));
          for (const r of rows || []) {
            const line = LK.el('div', { class: 'lk-tip-r' });
            if (r.color) line.append(LK.el('i', { style: { background: r.color, height: r.dot ? '7px' : '2px', width: r.dot ? '7px' : '12px', borderRadius: r.dot ? '50%' : '1px' } }));
            line.append(LK.el('b', { text: r.value }), LK.el('span', { text: r.label || '' }));
            b.append(line);
          }
          if (note) b.append(LK.el('div', { class: 'lk-tip-n', text: note }));
          b.style.display = 'block';
          const W = window.innerWidth, H = window.innerHeight, w = b.offsetWidth, h = b.offsetHeight;
          let x = ev.clientX + 14, y = ev.clientY + 14;
          if (x + w > W - 8) x = ev.clientX - w - 14;
          if (y + h > H - 8) y = ev.clientY - h - 14;
          b.style.left = Math.max(8, x) + 'px';
          b.style.top = Math.max(8, y) + 'px';
        },
        hide() { if (box) box.style.display = 'none'; },
      };
    })();

    // re-render on width change (debounced); render(width) must be idempotent
    LK.responsive = function (el, render) {
      let w = 0, t = 0;
      const go = () => { const nw = Math.round(el.clientWidth); if (nw && nw !== w) { w = nw; render(w); } };
      if ('ResizeObserver' in window) new ResizeObserver(() => { clearTimeout(t); t = setTimeout(go, 60); }).observe(el);
      else window.addEventListener('resize', () => { clearTimeout(t); t = setTimeout(go, 120); });
      go();
      return { redraw() { if (w) render(w); } };
    };
    // run fn once: when el comes near the viewport, or earlier, when the browser is idle after load. Building a
    // chapter's charts blocks the main thread for a few hundred ms, which a reader feels if it happens mid-scroll,
    // so the chapters are warmed up one by one in idle time and scrolling in later finds them ready.
    let warm = Promise.resolve();
    const idle = window.requestIdleCallback ? (cb) => requestIdleCallback(cb, { timeout: 3000 }) : (cb) => setTimeout(cb, 200);
    LK.onVisible = function (el, fn, margin = '300px') {
      let done = false, io = null;
      const run = () => { if (done) return; done = true; if (io) io.disconnect(); fn(); };
      if (!('IntersectionObserver' in window)) { run(); return; }
      io = new IntersectionObserver((es) => { if (es.some((e) => e.isIntersecting)) run(); }, { rootMargin: margin });
      io.observe(el);
      warm = warm.then(() => new Promise((res) => idle(() => { run(); res(); })));
    };

    // styled d3 axis: faint domain, hairline solid grid optional, mono ticks
    LK.axis = function (g, axis, { grid = 0, gridLen = 0, horizontal = true } = {}) {
      g.call(axis);
      g.selectAll('.domain').attr('stroke', 'rgba(255,255,255,0.16)');
      g.selectAll('.tick line').attr('stroke', grid ? 'rgba(255,255,255,0.055)' : 'rgba(255,255,255,0.16)');
      if (grid) g.selectAll('.tick line').attr(horizontal ? 'x2' : 'y2', gridLen);
      g.selectAll('.tick text').attr('fill', '#7b8497').attr('font-family', 'IBM Plex Mono, monospace').attr('font-size', 9.5);
      return g;
    };
    LK.svg = function (el, w, h) {
      d3.select(el).selectAll('svg').remove();
      return d3.select(el).append('svg').attr('width', w).attr('height', h).attr('viewBox', `0 0 ${w} ${h}`)
        .attr('font-family', 'IBM Plex Mono, monospace').style('display', 'block').style('max-width', '100%');
    };
    LK.legend = function (el, items) {        // items: [{label, color, kind: 'line'|'dot'|'rect'|'ring'}]
      const box = typeof el === 'string' ? LK.$(el) : el;
      box.replaceChildren(...items.map((it) => LK.el('span', { class: 'lk-key ' + (it.kind || 'line') },
        LK.el('i', { style: { '--c': it.color } }), it.label)));
    };

    // scrollspy rail: highlights the section in view, chapters get their own accent
    LK.rail = function (railSel) {
      const rail = LK.$(railSel);
      if (!rail || !('IntersectionObserver' in window)) return;
      const links = LK.$$('a[href^="#"]', rail);
      const map = new Map(links.map((a) => [a.getAttribute('href').slice(1), a]));
      // keep the active link in view by scrolling the rail sideways, and only the rail. Never scrollIntoView here:
      // the page's scroll-padding-top makes the sticky rail count as hidden, so the browser pulled the whole page
      // back up 48px at every section boundary, mid-scroll.
      const reveal = (a) => {
        const r = a.getBoundingClientRect(), box = rail.getBoundingClientRect(), pad = 24;
        const dx = r.left < box.left + pad ? r.left - box.left - pad : r.right > box.right - pad ? r.right - box.right + pad : 0;
        if (dx) rail.scrollTo({ left: rail.scrollLeft + dx, behavior: LK.reduced ? 'auto' : 'smooth' });
      };
      const io = new IntersectionObserver((es) => {
        for (const e of es) if (e.isIntersecting) {
          links.forEach((a) => a.classList.remove('on'));
          const a = map.get(e.target.id);
          if (a) { a.classList.add('on'); reveal(a); }
        }
      }, { rootMargin: '-35% 0px -60% 0px' });
      for (const id of map.keys()) { const s = document.getElementById(id); if (s) io.observe(s); }
    };

    // ── the sky: a starfield with a slowly breathing neural-network constellation ─────────────────────────
    // opts: {layers: [2,3,1] node counts, anchor: 0..1 horizontal centre, labels: bool}
    LK.sky = function (canvas, opts = {}) {
      const ctx = canvas.getContext('2d');
      const layers = opts.layers || [2, 4, 4, 1];
      let W = 0, H = 0, stars = null, far = null, raf = 0, visible = true, nodes = [], edges = [], pulses = [];
      const t0 = performance.now();
      const rnd = LK.rng(opts.seed || 7);
      function starLayer(density, bright) {
        const dpr = Math.min(window.devicePixelRatio || 1, 2), c = document.createElement('canvas');
        c.width = Math.max(2, Math.round(W * dpr)); c.height = Math.max(2, Math.round(H * dpr));
        const g = c.getContext('2d');
        for (let i = 0; i < Math.round(W * H / density); i++) {
          g.fillStyle = `rgba(190,208,255,${(bright ? 0.45 + Math.random() * 0.4 : 0.12 + Math.random() * 0.2).toFixed(2)})`;
          g.beginPath();
          g.arc(Math.random() * c.width, Math.random() * c.height, (0.4 + Math.random() * (bright ? 1 : 0.55)) * dpr, 0, Math.PI * 2);
          g.fill();
        }
        return c;
      }
      function layout() {
        const cx = W * (opts.anchor ?? 0.68), span = Math.min(W * 0.5, 560), top = H * 0.16, bottom = H * 0.84;
        nodes = []; edges = [];
        layers.forEach((n, li) => {
          const x = cx - span / 2 + span * (li / (layers.length - 1));
          for (let k = 0; k < n; k++) {
            const y = n === 1 ? (top + bottom) / 2 : top + (bottom - top) * (k + 0.5) / n;
            nodes.push({ x, y, li, k, ph: rnd() * Math.PI * 2, r: li === 0 || li === layers.length - 1 ? 5.5 : 4.2 });
          }
        });
        for (const a of nodes) for (const b of nodes) if (b.li === a.li + 1) edges.push({ a, b, w: rnd() * 2 - 1 });
      }
      function resize() {
        const r = canvas.getBoundingClientRect();
        W = r.width; H = r.height;
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        canvas.width = Math.round(W * dpr); canvas.height = Math.round(H * dpr);
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        stars = far = null;
        layout();
        if (!raf) draw(performance.now());
      }
      function draw(now) {
        raf = 0;
        if (W < 40 || H < 40) return;
        const s = LK.reduced ? 12 : (now - t0) / 1000;
        if (!stars) { stars = starLayer(9000, true); far = starLayer(2600, false); }
        ctx.clearRect(0, 0, W, H);
        ctx.globalAlpha = 0.55 + 0.25 * Math.sin(s * 0.3); ctx.drawImage(far, 0, 0, W, H);
        ctx.globalAlpha = 0.75 + 0.25 * Math.sin(1.7 + s * 0.2); ctx.drawImage(stars, 0, 0, W, H);
        ctx.globalAlpha = 1;
        // edges: positive weights ice, negative red; breathing alpha
        for (const e of edges) {
          const a = 0.10 + 0.10 * Math.abs(e.w) * (0.6 + 0.4 * Math.sin(s * 0.7 + e.a.ph));
          ctx.strokeStyle = e.w >= 0 ? `rgba(79,195,247,${a.toFixed(3)})` : `rgba(240,96,96,${(a * 0.85).toFixed(3)})`;
          ctx.lineWidth = 0.6 + 1.4 * Math.abs(e.w);
          ctx.beginPath(); ctx.moveTo(e.a.x, e.a.y); ctx.lineTo(e.b.x, e.b.y); ctx.stroke();
        }
        // signals travelling forward along random edges
        if (!LK.reduced && Math.random() < 0.08 && pulses.length < 24) {
          const e = edges[Math.floor(Math.random() * edges.length)];
          if (e && e.a.li === 0) pulses.push({ e, t: 0, sp: 0.006 + Math.random() * 0.008 });
        }
        for (const p of pulses) {
          p.t += p.sp;
          const x = LK.lerp(p.e.a.x, p.e.b.x, p.t), y = LK.lerp(p.e.a.y, p.e.b.y, p.t);
          const g = ctx.createRadialGradient(x, y, 0, x, y, 7);
          g.addColorStop(0, 'rgba(245,166,35,0.95)'); g.addColorStop(1, 'rgba(245,166,35,0)');
          ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, 7, 0, Math.PI * 2); ctx.fill();
          if (p.t >= 1) {          // hand the signal on to a random next-layer edge
            const nxt = edges.filter((e) => e.a === p.e.b);
            if (nxt.length && Math.random() < 0.9) { p.e = nxt[Math.floor(Math.random() * nxt.length)]; p.t = 0; } else p.dead = true;
          }
        }
        pulses = pulses.filter((p) => !p.dead);
        for (const n of nodes) {
          const glow = 0.5 + 0.5 * Math.sin(s * 0.9 + n.ph);
          const g = ctx.createRadialGradient(n.x, n.y, 0, n.x, n.y, n.r * 4);
          g.addColorStop(0, `rgba(79,195,247,${(0.28 + 0.2 * glow).toFixed(3)})`); g.addColorStop(1, 'rgba(79,195,247,0)');
          ctx.fillStyle = g; ctx.beginPath(); ctx.arc(n.x, n.y, n.r * 4, 0, Math.PI * 2); ctx.fill();
          ctx.fillStyle = '#e8eef7'; ctx.beginPath(); ctx.arc(n.x, n.y, n.r * (0.8 + 0.2 * glow), 0, Math.PI * 2); ctx.fill();
          ctx.strokeStyle = 'rgba(5,8,16,0.9)'; ctx.lineWidth = 2; ctx.stroke();
        }
        if (!LK.reduced && visible) raf = requestAnimationFrame(draw);
      }
      if ('IntersectionObserver' in window) {
        new IntersectionObserver((es) => {
          visible = es[0].isIntersecting;
          if (visible && !raf) raf = requestAnimationFrame(draw);
        }).observe(canvas);
      }
      if ('ResizeObserver' in window) new ResizeObserver(resize).observe(canvas); else window.addEventListener('resize', resize);
      resize();
    };
  }

  root.LK = LK;
})(typeof window !== 'undefined' ? window : this);
