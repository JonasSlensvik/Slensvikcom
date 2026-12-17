/* The gate's two dragons (2026-12-16, redrawn the same evening after Jonas sent the feel he wanted: Yifan's
   brushstroke-dragon tattoo). Each dragon is one sweeping S of dry-brush ink: a wet core, ~50 bristles whose ink runs
   out unevenly (飞白, "flying white"), stray hairs at the edges, smoky wisps where the body loops, spatter, a tail that
   thins to a hairline, and a small fine-line head with a flowing mane. One is black ink, one gold ink (gold
   calligraphy on red paper); they rise either side of the moon gate and meet at the flaming pearl (二龙戏珠).

   Depth: where a body crosses the ring line it passes through the gate, so the part inside the opening is drawn on
   the back canvas (under the ring, faded by CSS) and the rest on the front canvas (over the ring, under the text).
   On load each dragon paints itself head to tail (wet ink pooling at the brush); then the bodies breathe, a slow wave
   runs down them, now and then a head rises to the pearl, the whiskers float, and the pearl leans toward the pointer (a
   tap on a phone pulls it). Gold ink has a bright ridge, black ink a faint lacquer sheen; where a streak runs dry a grain
   of ink stays on the paper. Behind: 祥云 clouds and gold-leaf flecks (洒金) that glint as they turn. burst() sends the
   dragons up and away as the gate opens.

   Dragons.create({ back, front, ring: () => ({ cx, cy, r }), reduced }) → { start, stop, burst, resize, frame } */
window.Dragons = (function () {
  'use strict';
  const TAU = Math.PI * 2;
  const N = 150;                                   // points along a body, head (0) → tail (N − 1)

  function rng(seed) {                             // mulberry32: the same texture on every load
    let a = seed >>> 0;
    return function () {
      a |= 0; a = a + 0x6D2B79F5 | 0;
      let t = Math.imul(a ^ a >>> 15, 1 | a);
      t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
      return ((t ^ t >>> 14) >>> 0) / 4294967296;
    };
  }
  const smooth = (e0, e1, x) => { const k = Math.min(1, Math.max(0, (x - e0) / (e1 - e0))); return k * k * (3 - 2 * k); };
  function noise(knots, t) {                       // smooth value noise on [0, 1]
    const x = Math.min(0.9999, Math.max(0, t)) * (knots.length - 1), i = Math.floor(x), f = x - i, s = f * f * (3 - 2 * f);
    return knots[i] + (knots[i + 1] - knots[i]) * s;
  }

  const INKS = {
    ink:  { rgb: '22,8,10', wash: 0.2, glow: 'rgba(255,196,128,0.34)', eye: '#F3C977', gap: 'rgba(160,40,44,0.9)', rim: 'rgba(255,214,150,0.55)',
            sheen: 'rgba(255,226,205,0.17)' },     // wet ink catches a little light, like lacquer
    gold: { rgb: '248,214,146', wash: 0.11, glow: 'rgba(255,214,140,0.30)', eye: '#5A0F14', gap: 'rgba(150,34,40,0.8)', rim: 'rgba(255,240,200,0.6)',
            sheen: 'rgba(255,250,228,0.7)' },      // the bright ridge that makes gold ink look metallic
  };

  // the bodies, tail → head, in ring radii from the ring's centre (y down): an S down each side of the gate,
  // the tail curling out at the lower corner (clear of the name form), the head turned to the pearl at the top
  const PATHS = {
    left:  [[-0.98, 1.02], [-1.33, 0.72], [-1.22, 0.33], [-0.8, 0.12], [-0.68, -0.2], [-1.04, -0.5], [-0.92, -0.9], [-0.56, -1.12], [-0.3, -1.09]],
    right: [[1.02, 0.99], [1.35, 0.64], [1.2, 0.25], [0.78, 0.03], [0.7, -0.3], [1.06, -0.59], [0.94, -0.95], [0.58, -1.13], [0.31, -1.08]],
  };

  function width(t) {                              // half-width profile, head → tail, like one stroke of a big brush
    if (t < 0.05) return 0.4 + t / 0.05 * 0.2;
    if (t < 0.4) return 0.6 + 0.4 * Math.sin((t - 0.05) / 0.35 * Math.PI / 2);
    if (t < 0.72) return 1 - 0.6 * (t - 0.4) / 0.32;
    return Math.max(0.03, 0.4 * Math.pow(1 - (t - 0.72) / 0.28, 1.7));
  }

  function makeDragon(side, ink, seed, delay) {
    const R = rng(seed), knots = (n, a) => Array.from({ length: n }, () => (R() * 2 - 1) * (a || 1));
    const bristles = [];
    const B = 46;
    for (let k = 0; k < B; k++) {                  // each bristle carries its own load of ink (bias) and runs dry in long streaks
      bristles.push({ o: -1 + 2 * (k + 0.5) / B + (R() - 0.5) * (1.4 / B), kn: knots(13), kf: knots(48), bias: (R() - 0.5) * 0.6,
                      w: 0.8 + R() * 1.9, a: 0.55 + R() * 0.42, j: (R() - 0.5) * 0.08 });
    }
    for (let k = 0; k < 14; k++) {                 // stray hairs outside the edges
      bristles.push({ o: (k % 2 ? 1 : -1) * (1.03 + R() * 0.3), kn: knots(13), kf: knots(48), bias: 0, w: 0.45 + R() * 0.6, a: 0.25 + R() * 0.3, j: 0, stray: true });
    }
    for (let k = 0; k < 4; k++) {                  // the sheen: a few light bristles on the side that faces the light
      bristles.push({ o: -0.36 + k * 0.08, kn: knots(13), kf: knots(48), bias: 0.2, w: 0.8 + R() * 0.5, a: 1, j: 0, sheen: true });
    }
    return {
      side, ink: INKS[ink], seed, delay, ph: R() * TAU, bristles,
      pressure: knots(9, 0.22),
      splats: Array.from({ length: 11 }, () => ({ t: 0.12 + R() * 0.78, s: R() < 0.5 ? -1 : 1, d: 1.5 + R() * 2.2, r: 0.7 + R() * 2.4, a: 0.45 + R() * 0.45 })),
      wisps: Array.from({ length: 16 }, (_, i) => ({ t: 0.42 + (i % 4) * 0.055 + R() * 0.03, s: i < 8 ? 1 : -1, l: 3 + R() * 5, b: 0.8 + R() * 2.2, a: 0.12 + R() * 0.2, w: 0.5 + R() * 0.7 })),
      mane: Array.from({ length: 20 }, () => ({ sx: -0.05 + R() * 0.42, sy: 0.06 + R() * 0.3, ex: -0.7 - R() * 1.0, ey: 0.05 + R() * 0.65, c: R(), w: 0.6 + R() * 1.1, a: 0.5 + R() * 0.45, p: R() * TAU })),
      beard: Array.from({ length: 6 }, () => ({ sx: 0.12 + R() * 0.4, ex: -0.3 - R() * 0.6, ey: -0.3 - R() * 0.45, w: 0.6 + R() * 0.8, a: 0.4 + R() * 0.4, p: R() * TAU })),
    };
  }

  function create(opts) {
    const back = opts.back, front = opts.front;
    const bx = back.getContext('2d'), fx = front.getContext('2d');
    const reduced = !!opts.reduced;
    let W = 0, H = 0, dpr = 1, raf = 0, last = 0, t = 0, running = false, burstAt = -1, pull = 0;
    const dragons = [makeDragon('left', 'ink', 18042028, 0.15), makeDragon('right', 'gold', 2028, 0.75)];
    const lean = { x: 0, y: 0, tx: 0, ty: 0 };     // the pearl's lean toward the pointer, in ring radii

    // 祥云 clouds and flecks of gold leaf (洒金, like red wedding paper) behind everything
    const clouds = [], flecks = [];
    function seed() {
      clouds.length = 0; flecks.length = 0;
      const n = W < 700 ? 4 : 7;
      for (let i = 0; i < n; i++) {
        clouds.push({ x: Math.random() * W, y: H * (0.08 + 0.84 * ((i + Math.random() * 0.6) / n)), s: (W < 700 ? 0.5 : 0.75) * (0.55 + Math.random() * 0.7),
                      v: 3 + Math.random() * 7, flip: Math.random() < 0.5 ? -1 : 1, a: 0.13 + Math.random() * 0.16 });
      }
      const m = Math.round(Math.min(110, W * H / 11000));
      for (let i = 0; i < m; i++) {
        const sz = 0.9 + Math.pow(Math.random(), 2.2) * 4.2;
        flecks.push({ x: Math.random(), y: Math.random(), s: sz, a: Math.random() * TAU, va: (Math.random() - 0.5) * 0.9, vy: 0.003 + Math.random() * 0.006,
                      p: Math.random() * TAU, k: [0.6 + Math.random() * 0.5, 0.6 + Math.random() * 0.5, 0.6 + Math.random() * 0.5, 0.6 + Math.random() * 0.5] });
      }
    }
    function resize() {
      dpr = Math.min(window.devicePixelRatio || 1, 2);
      W = back.clientWidth; H = back.clientHeight;
      for (const c of [back, front]) { c.width = Math.round(W * dpr); c.height = Math.round(H * dpr); }
      bx.setTransform(dpr, 0, 0, dpr, 0, 0); fx.setTransform(dpr, 0, 0, dpr, 0, 0);
      seed();
      if (!running) frame();
    }

    // ── a body: control points that drift, a Catmull–Rom curve, resampled by arc length, a wave down it ────────
    function spine(d, ring) {
      const R = ring.r, k = pull, path = PATHS[d.side], last = path.length - 1, narrow = ring.cx - 1.32 * R < 8;
      const cp = path.map(([x, y], i) => {
        const ph = d.ph + i * 0.93;
        let dx = Math.sin(t * 0.33 + ph) * 0.032 + Math.sin(t * 0.17 + ph * 1.7) * 0.018;
        let dy = Math.cos(t * 0.29 + ph * 1.3) * 0.028;
        if (i >= last - 1) {
          const f = i === last ? 0.75 : 0.35;
          dx += lean.x * f; dy += lean.y * f;
          const c = (t + d.ph * 2.3) % 11 - 6;                    // now and then a head rises to the pearl
          dy -= Math.exp(-c * c / 0.9) * (i === last ? 0.07 : 0.035);
        }
        let X = x + dx, Y = y + dy;
        if (narrow && Math.abs(X) > 0.9) X = Math.sign(X) * (0.9 + (Math.abs(X) - 0.9) * 0.42);   // phones: keep the S on screen
        if (k > 0) { Y -= k * k * (1.9 + i * 0.05); X *= 1 - 0.3 * k; }
        return [ring.cx + X * R, ring.cy + Y * R];
      });
      const dense = [];
      const P = [cp[0], ...cp, cp[last]];
      for (let i = 1; i < P.length - 2; i++) {
        const [p0, p1, p2, p3] = [P[i - 1], P[i], P[i + 1], P[i + 2]];
        for (let s = 0; s < 20; s++) {
          const u = s / 20, u2 = u * u, u3 = u2 * u;
          dense.push([0, 1].map(j => 0.5 * (2 * p1[j] + (-p0[j] + p2[j]) * u + (2 * p0[j] - 5 * p1[j] + 4 * p2[j] - p3[j]) * u2 + (-p0[j] + 3 * p1[j] - 3 * p2[j] + p3[j]) * u3)));
        }
      }
      dense.push(cp[last]);
      const cum = [0];
      for (let i = 1; i < dense.length; i++) cum.push(cum[i - 1] + Math.hypot(dense[i][0] - dense[i - 1][0], dense[i][1] - dense[i - 1][1]));
      const total = cum[cum.length - 1], pts = [];
      let j = 0;
      for (let n = 0; n < N; n++) {                 // head first
        const target = total * (1 - n / (N - 1));
        while (j < cum.length - 2 && cum[j + 1] < target) j++;
        while (j > 0 && cum[j] > target) j--;
        const f = (target - cum[j]) / ((cum[j + 1] - cum[j]) || 1);
        pts.push({ x: dense[j][0] + (dense[j + 1][0] - dense[j][0]) * f, y: dense[j][1] + (dense[j + 1][1] - dense[j][1]) * f, t: n / (N - 1) });
      }
      frames(pts, ring);
      for (const p of pts) {                       // the wave, travelling head → tail
        const env = Math.pow(Math.sin(Math.PI * Math.min(1, p.t * 1.08)), 0.8);
        const u = Math.sin((p.t * 1.7 - t * 0.21) * TAU + d.ph) * R * 0.032 * env * (1 + 2.5 * k);
        p.x += p.nx * u; p.y += p.ny * u;
      }
      frames(pts, ring);
      let layer = Math.hypot(pts[0].x - ring.cx, pts[0].y - ring.cy) >= R ? 'f' : 'b';
      let outside = layer === 'f';
      for (const p of pts) {
        const out = Math.hypot(p.x - ring.cx, p.y - ring.cy) >= R;
        if (out !== outside) { outside = out; layer = layer === 'f' ? 'b' : 'f'; }
        p.layer = layer;
        p.w = width(p.t) * R * 0.07 * (0.86 + 0.6 * noise(d.pressure, p.t));    // the brush presses and lifts
      }
      return pts;
    }
    function frames(pts, ring) {
      for (let i = 0; i < pts.length; i++) {
        const a = pts[Math.max(0, i - 1)], b = pts[Math.min(pts.length - 1, i + 1)];
        let dx = a.x - b.x, dy = a.y - b.y; const l = Math.hypot(dx, dy) || 1; dx /= l; dy /= l;   // toward the head
        let nx = -dy, ny = dx;
        if (nx * (pts[i].x - ring.cx) + ny * (pts[i].y - ring.cy) < 0) { nx = -nx; ny = -ny; }  // away from the gate
        Object.assign(pts[i], { dx, dy, nx, ny });
      }
    }

    // ── the brush ──────────────────────────────────────────────────────────────────────────────────────────────
    function wash(ctx, run, d, alpha) {
      if (run.length < 2) return;
      ctx.beginPath();
      run.forEach((p, i) => { const x = p.x + p.nx * p.w * 0.9, y = p.y + p.ny * p.w * 0.9; i ? ctx.lineTo(x, y) : ctx.moveTo(x, y); });
      for (let i = run.length - 1; i >= 0; i--) { const p = run[i]; ctx.lineTo(p.x - p.nx * p.w * 0.9, p.y - p.ny * p.w * 0.9); }
      ctx.closePath();
      ctx.save();
      ctx.shadowColor = d.ink.glow; ctx.shadowBlur = 16;
      ctx.fillStyle = `rgba(${d.ink.rgb},${d.ink.wash * alpha})`; ctx.fill();
      ctx.restore();
    }
    function bristles(ctx, run, d, alpha, sc) {
      ctx.lineCap = 'round'; ctx.lineJoin = 'round';
      const grains = [];
      for (const b of d.bristles) {
        ctx.strokeStyle = b.sheen ? d.ink.sheen : `rgba(${d.ink.rgb},${(b.a * alpha).toFixed(3)})`;
        if (b.sheen && alpha < 1) ctx.globalAlpha = alpha;
        ctx.lineWidth = b.w * sc;
        ctx.beginPath();
        let pen = false, lx = 0, ly = 0;
        for (const p of run) {
          const press = 0.72 + noise(d.pressure, p.t);
          const dry = 0.08 + 0.5 * smooth(0.3, 0.62, p.t) - 0.28 * smooth(0.8, 0.95, p.t) - 0.12 * (1 - smooth(0, 0.1, p.t));
          const ink = press + b.bias + noise(b.kn, p.t) * 0.62 + noise(b.kf, p.t) * 0.22 - dry - Math.pow(Math.abs(b.o), 2.4) * 0.6 - (b.stray ? 0.5 : 0);
          if (ink > (b.sheen ? 0.62 : 0.22)) {
            const x = p.x + p.nx * p.w * b.o + p.dx * b.j * p.w, y = p.y + p.ny * p.w * b.o + p.dy * b.j * p.w;
            pen ? ctx.lineTo(x, y) : ctx.moveTo(x, y); pen = true; lx = x; ly = y;
          } else {
            if (pen && !b.sheen && !b.stray && grains.length < 90) grains.push(lx - p.dx * 2.5 * sc, ly - p.dy * 2.5 * sc);
            pen = false;
          }
        }
        ctx.stroke();
        ctx.globalAlpha = 1;
      }
      ctx.fillStyle = `rgba(${d.ink.rgb},${(0.55 * alpha).toFixed(3)})`;    // ink caught on the paper where a streak runs dry
      ctx.beginPath();
      for (let i = 0; i < grains.length; i += 2) { ctx.moveTo(grains[i] + 0.8 * sc, grains[i + 1]); ctx.arc(grains[i], grains[i + 1], 0.8 * sc, 0, TAU); }
      ctx.fill();
    }
    function wisps(d, pts, alpha, sc) {          // smoke peeling off the body where it loops
      for (const w of d.wisps) {
        const p = pts[Math.round(w.t * (N - 1))]; if (!p || p.t > reveals(d)) continue;
        const ctx = p.layer === 'b' ? bx : fx;
        const sx = p.x + p.nx * p.w * 0.7 * w.s, sy = p.y + p.ny * p.w * 0.7 * w.s;
        const sway = Math.sin(t * 0.8 + w.t * 20) * p.w * 0.6;
        const ex = sx - p.dx * p.w * w.l + p.nx * p.w * w.b * w.s + sway, ey = sy - p.dy * p.w * w.l + p.ny * p.w * w.b * w.s;
        ctx.beginPath(); ctx.moveTo(sx, sy);
        ctx.bezierCurveTo(sx - p.dx * p.w * 2 + p.nx * p.w * w.s * 1.6, sy - p.dy * p.w * 2 + p.ny * p.w * w.s * 1.6,
                          ex + p.dx * p.w * 1.5, ey + p.dy * p.w * 1.5, ex, ey);
        ctx.strokeStyle = `rgba(${d.ink.rgb},${(w.a * alpha).toFixed(3)})`; ctx.lineWidth = w.w * sc; ctx.stroke();
      }
    }
    function splats(d, pts, alpha, sc) {
      for (const s of d.splats) {
        const p = pts[Math.round(s.t * (N - 1))]; if (!p || p.t > reveals(d)) continue;
        const ctx = p.layer === 'b' ? bx : fx;
        const x = p.x + p.nx * p.w * s.d * s.s, y = p.y + p.ny * p.w * s.d * s.s;
        ctx.fillStyle = `rgba(${d.ink.rgb},${(s.a * alpha).toFixed(3)})`;
        ctx.beginPath(); ctx.arc(x, y, s.r * sc, 0, TAU); ctx.fill();
        ctx.beginPath(); ctx.arc(x + s.r * 2.2 * sc * s.s, y - s.r * 1.4 * sc, s.r * 0.4 * sc, 0, TAU); ctx.fill();
      }
    }
    function tailCurl(ctx, d, p, alpha, sc) {
      ctx.beginPath(); ctx.moveTo(p.x, p.y);
      const L = 18 * sc;
      ctx.bezierCurveTo(p.x - p.dx * L, p.y - p.dy * L, p.x - p.dx * L * 1.4 + p.nx * L * 0.9, p.y - p.dy * L * 1.4 + p.ny * L * 0.9,
                        p.x - p.dx * L * 0.7 + p.nx * L * 1.1, p.y - p.dy * L * 0.7 + p.ny * L * 1.1);
      ctx.strokeStyle = `rgba(${d.ink.rgb},${0.85 * alpha})`; ctx.lineWidth = 1 * sc; ctx.lineCap = 'round'; ctx.stroke();
    }

    // the head: a small, finely drawn head with antlers, a flowing mane and long whiskers
    function head(ctx, d, p, R, alpha) {
      const L = R * 0.225, ang = Math.atan2(p.dy, p.dx), px = 1 / L;
      ctx.save();
      ctx.globalAlpha = alpha;
      ctx.translate(p.x, p.y); ctx.rotate(ang);
      const flip = (-Math.sin(ang) * p.nx + Math.cos(ang) * p.ny) < 0 ? -1 : 1;     // local +y = the back
      ctx.scale(L, L * flip);
      ctx.lineCap = 'round'; ctx.lineJoin = 'round';
      const ink = (a) => `rgba(${d.ink.rgb},${a})`;
      for (const m of d.mane) {                      // the mane streams back into the body
        const s = Math.sin(t * 1.5 + m.p) * 0.08;
        ctx.beginPath(); ctx.moveTo(m.sx, m.sy);
        ctx.bezierCurveTo(m.sx - 0.3, m.sy + 0.25 * m.c + s, (m.sx + m.ex) / 2, m.ey + 0.15 - s, m.ex, m.ey + s * 2);
        ctx.strokeStyle = ink(m.a); ctx.lineWidth = m.w * px; ctx.stroke();
      }
      for (const b of d.beard) {
        const s = Math.sin(t * 1.3 + b.p) * 0.06;
        ctx.beginPath(); ctx.moveTo(b.sx, -0.1);
        ctx.quadraticCurveTo((b.sx + b.ex) / 2, b.ey * 0.5 + s, b.ex, b.ey + s);
        ctx.strokeStyle = ink(b.a); ctx.lineWidth = b.w * px; ctx.stroke();
      }
      for (const [ox, oy, sc] of [[0.18, 0.3, 1], [0.3, 0.27, 0.78]]) {          // antlers
        ctx.beginPath(); ctx.moveTo(ox, oy);
        ctx.bezierCurveTo(ox - 0.12 * sc, oy + 0.26 * sc, ox - 0.42 * sc, oy + 0.34 * sc, ox - 0.66 * sc, oy + 0.5 * sc);
        ctx.moveTo(ox - 0.3 * sc, oy + 0.29 * sc); ctx.quadraticCurveTo(ox - 0.31 * sc, oy + 0.46 * sc, ox - 0.22 * sc, oy + 0.6 * sc);
        ctx.strokeStyle = ink(0.95); ctx.lineWidth = 2.2 * px * sc; ctx.stroke();
      }
      // skull and open jaw, one silhouette: a spiked brow, an upturned snout, a fang, an angular jaw
      const mo = 0.05 + 0.035 * Math.sin(t * 1.4 + d.ph);
      ctx.beginPath();
      ctx.moveTo(-0.06, 0.16);
      ctx.lineTo(0.08, 0.3); ctx.lineTo(0.14, 0.46); ctx.lineTo(0.24, 0.33);      // brow spikes
      ctx.lineTo(0.31, 0.43); ctx.lineTo(0.38, 0.3);
      ctx.quadraticCurveTo(0.52, 0.25, 0.66, 0.22);
      ctx.quadraticCurveTo(0.78, 0.21, 0.84, 0.27);                                  // nose bridge bump
      ctx.quadraticCurveTo(0.9, 0.36, 0.98, 0.31);                                   // upturned nose
      ctx.quadraticCurveTo(1.06, 0.24, 1.03, 0.13);
      ctx.quadraticCurveTo(1.0, 0.05, 0.93, 0.05);
      ctx.lineTo(0.9, -0.07); ctx.lineTo(0.85, 0.03);                                // the fang
      ctx.lineTo(0.42, 0.01);
      ctx.lineTo(0.8, -0.08 - mo);
      ctx.quadraticCurveTo(0.9, -0.1 - mo, 0.88, -0.17 - mo);                        // jaw tip
      ctx.lineTo(0.84, -0.13 - mo); ctx.lineTo(0.76, -0.2 - mo);
      ctx.quadraticCurveTo(0.5, -0.22, 0.24, -0.2);
      ctx.lineTo(0.14, -0.24); ctx.lineTo(0.1, -0.15);                               // angular jaw corner
      ctx.quadraticCurveTo(0.0, -0.08, -0.06, 0.16);
      ctx.closePath();
      ctx.save(); ctx.shadowColor = d.ink.glow; ctx.shadowBlur = 10;
      ctx.fillStyle = ink(0.94); ctx.fill(); ctx.restore();
      ctx.strokeStyle = d.ink.rim; ctx.lineWidth = 0.7 * px; ctx.stroke();
      // cheek frills, sweeping back
      for (const [x0, y0, x1, y1] of [[0.06, 0.06, -0.32, -0.02], [0.06, -0.04, -0.28, -0.16], [0.1, 0.14, -0.26, 0.14]]) {
        ctx.beginPath(); ctx.moveTo(x0, y0); ctx.quadraticCurveTo((x0 + x1) / 2, y0 + 0.08, x1, y1 + Math.sin(t * 1.7 + x1 * 9) * 0.03);
        ctx.strokeStyle = ink(0.85); ctx.lineWidth = 1.6 * px; ctx.stroke();
      }
      // the paper showing through: brow, cheek, nose bridge, the mouth line, the nostril
      ctx.strokeStyle = d.ink.gap; ctx.lineWidth = 1.1 * px;
      ctx.beginPath(); ctx.moveTo(0.2, 0.26); ctx.quadraticCurveTo(0.36, 0.31, 0.5, 0.24); ctx.stroke();
      ctx.beginPath(); ctx.moveTo(0.08, 0.05); ctx.quadraticCurveTo(0.2, 0.13, 0.32, 0.08); ctx.stroke();
      ctx.beginPath(); ctx.moveTo(0.62, 0.17); ctx.quadraticCurveTo(0.74, 0.17, 0.82, 0.22); ctx.stroke();
      ctx.beginPath(); ctx.moveTo(0.46, 0.0); ctx.lineTo(0.82, -0.06 - mo * 0.6); ctx.stroke();
      ctx.beginPath(); ctx.arc(0.97, 0.2, 0.03, 0.4, 4.4); ctx.stroke();
      // eye
      ctx.beginPath(); ctx.ellipse(0.42, 0.19, 0.062, 0.032, -0.32, 0, TAU); ctx.fillStyle = d.ink.eye; ctx.fill();
      ctx.beginPath(); ctx.arc(0.445, 0.185, 0.018, 0, TAU); ctx.fillStyle = ink(1); ctx.fill();
      // whiskers, floating
      for (const [sx, sy, ph] of [[0.97, 0.08, 0], [0.92, 0.02, 1.9]]) {
        const a = Math.sin(t * 1.2 + ph + d.ph), b = Math.cos(t * 0.9 + ph);
        ctx.beginPath(); ctx.moveTo(sx, sy);
        ctx.bezierCurveTo(1.35, 0.12 + a * 0.12, 1.0, 0.62 + b * 0.14, 0.3, 0.6 + a * 0.18);
        ctx.quadraticCurveTo(-0.4, 0.56 + b * 0.24, -1.05, 0.86 + a * 0.22);
        ctx.strokeStyle = ink(0.9); ctx.lineWidth = 1 * px; ctx.stroke();
      }
      ctx.restore();
    }

    function cloud(ctx, c) {
      const s = c.s * 46;
      ctx.save(); ctx.translate(c.x, c.y); ctx.scale(c.flip, 1); ctx.globalAlpha = c.a;
      ctx.strokeStyle = '#F2CD84'; ctx.fillStyle = 'rgba(242,205,132,0.06)'; ctx.lineWidth = 1.2;
      ctx.beginPath();
      ctx.moveTo(-1.9 * s, 0.5 * s);
      ctx.arc(-1.25 * s, 0.1 * s, 0.62 * s, Math.PI * 0.85, Math.PI * 1.85);
      ctx.arc(0, -0.32 * s, 0.92 * s, Math.PI * 1.05, Math.PI * 1.95);
      ctx.arc(1.2 * s, 0.02 * s, 0.6 * s, Math.PI * 1.2, Math.PI * 2.15);
      ctx.quadraticCurveTo(1.4 * s, 0.62 * s, 0.6 * s, 0.56 * s);
      ctx.lineTo(-1.9 * s, 0.5 * s);
      ctx.fill(); ctx.stroke();
      for (const [x, y, r] of [[-1.25, 0, 0.62], [0, -0.32, 0.92], [1.2, 0.02, 0.6]]) {
        ctx.beginPath();
        for (let k = 0; k <= 44; k++) {
          const a = Math.PI * 1.45 + k / 44 * TAU * 1.15, rr = r * s * (0.78 - 0.62 * k / 44);
          const qx = x * s + Math.cos(a) * rr, qy = y * s + 0.08 * s + Math.sin(a) * rr;
          k ? ctx.lineTo(qx, qy) : ctx.moveTo(qx, qy);
        }
        ctx.stroke();
      }
      ctx.beginPath(); ctx.moveTo(-1.9 * s, 0.5 * s);
      ctx.bezierCurveTo(-2.8 * s, 0.52 * s, -3.2 * s, 1.0 * s, -3.9 * s, 0.7 * s);
      ctx.arc(-3.75 * s, 0.5 * s, 0.24 * s, Math.PI * 0.7, Math.PI * 2.3);
      ctx.stroke();
      ctx.restore();
    }
    function pearl(ctx, ring) {
      const x = ring.cx + lean.x * ring.r, y = ring.cy - ring.r * 1.05 + lean.y * ring.r + Math.sin(t * 1.3) * 3 - pull * ring.r * 0.4;
      const r = Math.max(6, ring.r * 0.04) * (1 + 0.8 * pull);
      const g = ctx.createRadialGradient(x, y, 0, x, y, r * 6);
      g.addColorStop(0, 'rgba(255,240,200,0.55)'); g.addColorStop(0.3, 'rgba(255,200,120,0.16)'); g.addColorStop(1, 'rgba(255,190,110,0)');
      ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, r * 6, 0, TAU); ctx.fill();
      const g2 = ctx.createRadialGradient(x - r * 0.35, y - r * 0.35, r * 0.1, x, y, r);
      g2.addColorStop(0, '#FFFDF4'); g2.addColorStop(0.6, '#F6E0B0'); g2.addColorStop(1, '#D9A85A');
      ctx.fillStyle = g2; ctx.beginPath(); ctx.arc(x, y, r, 0, TAU); ctx.fill();
      ctx.strokeStyle = 'rgba(255,214,140,0.55)'; ctx.lineWidth = 1;     // its flames, as brush flicks
      for (let k = 0; k < 7; k++) {
        const a = -Math.PI / 2 + (k - 3) * 0.42 + Math.sin(t * 2.6 + k) * 0.1, l = r * (1.6 + 0.5 * Math.sin(t * 3.1 + k * 1.7));
        ctx.beginPath(); ctx.moveTo(x + Math.cos(a) * r * 1.1, y + Math.sin(a) * r * 1.1);
        ctx.quadraticCurveTo(x + Math.cos(a - 0.3) * (r + l * 0.6), y + Math.sin(a - 0.3) * (r + l * 0.6), x + Math.cos(a + 0.15) * (r + l), y + Math.sin(a + 0.15) * (r + l));
        ctx.stroke();
      }
    }

    function reveals(d) {                           // how much of the body has been painted
      if (reduced) return 1;
      const k = Math.min(1, Math.max(0, (t - d.delay) / 2.4));
      return 1 - Math.pow(1 - k, 3);
    }

    // ── one frame ───────────────────────────────────────────────────────────────────────────────────────────────
    function frame() {
      const ring = opts.ring();
      bx.clearRect(0, 0, W, H); fx.clearRect(0, 0, W, H);
      for (const f of flecks) {                    // a fleck glints when its face turns to the light
        const a = f.a + t * f.va, x = f.x * W + Math.sin(t * 0.3 + f.p) * 6, y = ((f.y + t * f.vy) % 1) * H;
        const glint = Math.pow(Math.max(0, Math.cos(a * 2 + f.p)), 8), sq = 0.35 + 0.65 * Math.abs(Math.cos(a));
        bx.fillStyle = glint > 0.05 ? `rgba(255,${226 + glint * 26 | 0},${170 + glint * 70 | 0},${0.35 + glint * 0.6})` : 'rgba(226,176,96,0.34)';
        bx.beginPath();
        for (let q = 0; q < 4; q++) {
          const r = f.s * f.k[q], qa = a + q * Math.PI / 2;
          const px = x + Math.cos(qa) * r, py = y + Math.sin(qa) * r * sq;
          q ? bx.lineTo(px, py) : bx.moveTo(px, py);
        }
        bx.fill();
      }
      for (const c of clouds) cloud(bx, c);
      pearl(fx, ring);
      const sc = Math.max(0.55, Math.min(1.4, ring.r / 260));
      const fade = burstAt >= 0 ? Math.max(0, 1 - Math.max(0, pull - 0.35) / 0.55) : 1;
      for (const d of dragons) {
        const rev = reveals(d);
        if (rev <= 0) continue;
        const pts = spine(d, ring);
        const shown = Math.max(2, Math.round(rev * (N - 1)) + 1);
        const runs = [];
        let cur = null;
        for (let i = 0; i < shown; i++) {
          const p = pts[i];
          if (!cur || cur.layer !== p.layer) { if (cur) cur.pts.push(p); cur = { layer: p.layer, pts: [p] }; runs.push(cur); }
          else cur.pts.push(p);
        }
        // the painting front is wetter: a touch more ink right where the brush is
        for (const run of runs) {
          const ctx = run.layer === 'b' ? bx : fx;
          wash(ctx, run.pts, d, fade);
          bristles(ctx, run.pts, d, fade, sc);
        }
        if (rev < 1) {                                // wet ink pools where the brush is
          const p = pts[shown - 1], ctx = p.layer === 'b' ? bx : fx, r = Math.max(4, p.w * 2.8);
          const g = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, r);
          g.addColorStop(0, `rgba(${d.ink.rgb},0.32)`); g.addColorStop(1, `rgba(${d.ink.rgb},0)`);
          ctx.fillStyle = g; ctx.beginPath(); ctx.arc(p.x, p.y, r, 0, TAU); ctx.fill();
        }
        wisps(d, pts, fade, sc);
        splats(d, pts, fade, sc);
        if (shown >= N) tailCurl(pts[N - 1].layer === 'b' ? bx : fx, d, pts[N - 1], fade, sc);
        const ha = reduced ? 1 : Math.min(1, Math.max(0, (t - d.delay) / 0.6)) * fade;
        head(pts[0].layer === 'b' ? bx : fx, d, pts[0], ring.r, ha);
      }
      if (burstAt >= 0) {                           // the gate opens: a ring of light
        const k = Math.min(1, (t - burstAt) / 1.4);
        const g = fx.createRadialGradient(ring.cx, ring.cy, 0, ring.cx, ring.cy, ring.r * (0.3 + k * 2.4));
        g.addColorStop(0, `rgba(255,236,190,${0.7 * (1 - k)})`); g.addColorStop(1, 'rgba(255,220,160,0)');
        fx.fillStyle = g; fx.fillRect(0, 0, W, H);
      }
    }

    function tick(now) {
      const dt = Math.min(0.05, (now - (last || now)) / 1000); last = now;
      t += dt;
      lean.x += (lean.tx - lean.x) * Math.min(1, dt * 2.2); lean.y += (lean.ty - lean.y) * Math.min(1, dt * 2.2);
      for (const c of clouds) { c.x -= c.v * dt * c.flip; if (c.x < -260) c.x = W + 220; if (c.x > W + 260) c.x = -220; }
      if (burstAt >= 0) pull = Math.min(1, pull + dt * 0.75);
      frame();
      if (running) raf = requestAnimationFrame(tick);
    }
    function onPointer(e) {                         // the pearl leans toward the pointer, a little
      if (e.pointerType === 'touch') return;
      const ring = opts.ring();
      const dx = (e.clientX - ring.cx) / ring.r, dy = (e.clientY - (ring.cy - ring.r * 1.06)) / ring.r;
      const l = Math.hypot(dx, dy) || 1, m = Math.min(0.16, l * 0.08);
      lean.tx = dx / l * m; lean.ty = Math.max(-0.08, Math.min(0.12, dy / l * m));
    }

    let tapTimer = 0;
    function onTap(e) {                             // on a phone there is no hover: a tap pulls the pearl, then it drifts home
      const ring = opts.ring();
      const dx = (e.clientX - ring.cx) / ring.r, dy = (e.clientY - (ring.cy - ring.r * 1.05)) / ring.r;
      const l = Math.hypot(dx, dy) || 1, m = Math.min(0.26, l * 0.12);
      lean.tx = dx / l * m; lean.ty = Math.max(-0.1, Math.min(0.2, dy / l * m));
      clearTimeout(tapTimer); tapTimer = setTimeout(() => { lean.tx = 0; lean.ty = 0; }, 1600);
    }
    function start() {
      if (reduced) { t = 6; frame(); return; }
      if (running) return;
      running = true; last = 0; raf = requestAnimationFrame(tick);
      window.addEventListener('pointermove', onPointer, { passive: true });
      window.addEventListener('pointerdown', onTap, { passive: true });
    }
    function stop() {
      running = false; cancelAnimationFrame(raf);
      window.removeEventListener('pointermove', onPointer); window.removeEventListener('pointerdown', onTap);
    }
    function burst() { burstAt = t; if (reduced) { pull = 1; frame(); } }

    window.addEventListener('resize', resize);
    resize();
    return { start, stop, burst, resize, frame, get time() { return t; }, set time(v) { t = v; } };
  }

  return { create };
})();
