/* The gate's two dragons (2026-12-16): a gold one and a jade one, after 金玉良缘 ("a match of gold and jade",
   the idiom for a perfect marriage). They coil around the moon gate in 3D: each body follows a tilted orbit whose
   radius is the ring's, so a dragon crosses the ring's plane exactly on the ring line. Parts behind the plane are
   drawn on the back canvas (under the ring, dimmed by CSS), parts in front on the front canvas (over the ring, under
   the text). Auspicious clouds (祥云) drift behind. No images: every scale, fin and whisker is drawn each frame.

   Dragons.create({ back, front, ring: () => ({ cx, cy, r }), reduced }) → { start, stop, burst, resize, frame } */
window.Dragons = (function () {
  'use strict';
  const TAU = Math.PI * 2;

  const PALETTES = {
    gold: { body: '#E4B04C', belly: '#F7E2A6', back: '#B9801F', line: '#6A3F0C', fin: '#EF7A3A', finLine: '#FFD98A',
            horn: '#F6E3B4', mane: ['#EF7A3A', '#D9472B', '#F5A24A'], whisker: '#FBE3A2', eye: '#FFF6DC' },
    jade: { body: '#4CA88B', belly: '#CDEBDC', back: '#2C7660', line: '#123F33', fin: '#F2C66A', finLine: '#FFF0C4',
            horn: '#F3E7C6', mane: ['#F2C66A', '#E39A3B', '#FFE29A'], whisker: '#E9F7EE', eye: '#FFF6DC' },
  };

  const N = 86;                 // spine points
  const DTH = 0.0255;           // orbit angle between spine points (body ≈ 125° of the orbit)

  function width(t) {            // body half-width profile, head (0) → tail (1)
    if (t < 0.3) return 0.6 + 0.4 * Math.sin(Math.min(1, t / 0.3) * Math.PI / 2);
    return 1 - 0.86 * Math.pow((t - 0.3) / 0.7, 1.5);
  }

  function create(opts) {
    const back = opts.back, front = opts.front;
    const bx = back.getContext('2d'), fx = front.getContext('2d');
    let W = 0, H = 0, dpr = 1, raf = 0, last = 0, t = 0, running = false;
    let speed = 1, spin = 0, pull = 0, burstAt = -1;
    const reduced = !!opts.reduced;

    const dragons = [
      { pal: PALETTES.gold, th: 0.6, dir: 1, tilt: 0.52, rot: -0.32, wob: 0 },
      { pal: PALETTES.jade, th: 0.6 + Math.PI * 1.04, dir: 1, tilt: -0.48, rot: 0.38, wob: 2.1 },
    ];

    // 祥云: clouds made of spiral curls with a trailing tail
    const clouds = [];
    function seedClouds() {
      clouds.length = 0;
      const n = W < 700 ? 5 : 8;
      for (let i = 0; i < n; i++) {
        clouds.push({ x: Math.random() * W, y: H * (0.08 + 0.84 * ((i + Math.random() * 0.6) / n)),
                      s: (W < 700 ? 0.55 : 0.8) * (0.55 + Math.random() * 0.75), v: 4 + Math.random() * 9,
                      flip: Math.random() < 0.5 ? -1 : 1, a: 0.16 + Math.random() * 0.2 });
      }
    }
    const dust = [];
    function seedDust() {
      dust.length = 0;
      const n = Math.round(Math.min(90, W * H / 16000));
      for (let i = 0; i < n; i++) dust.push({ x: Math.random(), y: Math.random(), r: 0.4 + Math.random() * 1.3,
                                               p: Math.random() * TAU, v: 0.004 + Math.random() * 0.01 });
    }

    function resize() {
      dpr = Math.min(window.devicePixelRatio || 1, 2);
      W = back.clientWidth; H = back.clientHeight;
      for (const c of [back, front]) { c.width = Math.round(W * dpr); c.height = Math.round(H * dpr); }
      bx.setTransform(dpr, 0, 0, dpr, 0, 0); fx.setTransform(dpr, 0, 0, dpr, 0, 0);
      seedClouds(); seedDust();
      if (!running) frame();
    }

    // ── orbit geometry ──────────────────────────────────────────────────────────────────────────────────────────
    function orbit(d, th, R) {
      // a circle of radius R tilted about the x axis, then turned in the screen plane; plus a slow vertical sway
      const rr = R * (1 + 0.045 * Math.sin(th) * Math.sin(th) * (1 + 0.5 * Math.sin(t * 0.4 + d.wob)));
      let x = rr * Math.cos(th), y = rr * Math.sin(th) * Math.cos(d.tilt), z = rr * Math.sin(th) * Math.sin(d.tilt);
      const c = Math.cos(d.rot), s = Math.sin(d.rot);
      return [x * c - y * s, x * s + y * c, z];
    }

    function spine(d, ring) {
      const R = ring.r * (1 - 0.62 * pull);
      const f = R * 4.2, pts = [];
      for (let i = 0; i <= N; i++) {
        const th = d.th - d.dir * i * DTH * (1 - 0.25 * pull);
        const [x, y, z] = orbit(d, th, R);
        const s = f / (f - z);
        pts.push({ x: ring.cx + x * s, y: ring.cy + y * s, z, s });
      }
      // swimming: a wave travelling head → tail across the body, in screen space
      for (let i = 0; i <= N; i++) {
        const a = pts[Math.max(0, i - 1)], b = pts[Math.min(N, i + 1)];
        let dx = a.x - b.x, dy = a.y - b.y; const l = Math.hypot(dx, dy) || 1; dx /= l; dy /= l;
        const env = Math.sin(Math.min(1, i / 10) * Math.PI / 2) * (1 - 0.4 * i / N);
        const u = Math.sin(i * 0.23 - t * 3.1 + d.wob) * R * 0.03 * env;
        pts[i].x += -dy * u; pts[i].y += dx * u;
      }
      // frames: forward direction (toward the head), normal pointing away from the ring centre (the back)
      for (let i = 0; i <= N; i++) {
        const a = pts[Math.max(0, i - 1)], b = pts[Math.min(N, i + 1)];
        let dx = a.x - b.x, dy = a.y - b.y; const l = Math.hypot(dx, dy) || 1; dx /= l; dy /= l;
        let nx = -dy, ny = dx;
        if (nx * (pts[i].x - ring.cx) + ny * (pts[i].y - ring.cy) < 0) { nx = -nx; ny = -ny; }
        pts[i].dx = dx; pts[i].dy = dy; pts[i].nx = nx; pts[i].ny = ny;
        pts[i].w = width(i / N) * R * 0.068 * pts[i].s;
      }
      return { pts, R };
    }

    // ── drawing helpers ─────────────────────────────────────────────────────────────────────────────────────────
    function edge(p, k) { return [p.x + p.nx * p.w * k, p.y + p.ny * p.w * k]; }

    function strip(ctx, run, k0, k1) {          // a band between two offsets across the body
      ctx.beginPath();
      run.forEach((p, i) => { const [x, y] = edge(p, k1); i ? ctx.lineTo(x, y) : ctx.moveTo(x, y); });
      for (let i = run.length - 1; i >= 0; i--) { const [x, y] = edge(run[i], k0); ctx.lineTo(x, y); }
      ctx.closePath();
    }

    function body(ctx, run, pal) {
      if (run.length < 2) return;
      strip(ctx, run, -1, 1);
      ctx.fillStyle = pal.body; ctx.fill();
      ctx.save(); ctx.clip();
      strip(ctx, run, 0.42, 1.05); ctx.fillStyle = pal.back; ctx.globalAlpha = 0.55; ctx.fill();
      strip(ctx, run, -1.05, -0.38); ctx.fillStyle = pal.belly; ctx.globalAlpha = 0.95; ctx.fill();
      ctx.globalAlpha = 1;
      // belly plates
      ctx.strokeStyle = pal.back; ctx.lineWidth = Math.max(0.6, run[0].s * 0.8); ctx.globalAlpha = 0.55;
      ctx.beginPath();
      for (const p of run) { const [x0, y0] = edge(p, -0.4); const [x1, y1] = edge(p, -1); ctx.moveTo(x0, y0); ctx.lineTo(x1, y1); }
      ctx.stroke();
      // scales: crescents opening toward the head, two staggered rows
      ctx.globalAlpha = 0.7; ctx.strokeStyle = pal.line; ctx.lineWidth = Math.max(0.6, run[0].s * 0.9);
      ctx.beginPath();
      run.forEach((p, i) => {
        if (p.idx % 2) return;
        const ang = Math.atan2(p.dy, p.dx);
        for (const [k, off] of [[0.62, 0], [0.12, 1]]) {
          if ((p.idx / 2 + off) % 2) continue;
          const [x, y] = edge(p, k);
          const r = p.w * 0.34;
          ctx.moveTo(x + Math.cos(ang + Math.PI / 2) * r, y + Math.sin(ang + Math.PI / 2) * r);
          ctx.arc(x, y, r, ang + Math.PI / 2, ang - Math.PI / 2, true);
        }
      });
      ctx.stroke();
      ctx.restore();
      strip(ctx, run, -1, 1);
      ctx.strokeStyle = pal.line; ctx.lineWidth = Math.max(0.8, run[0].s * 1.3); ctx.globalAlpha = 0.9; ctx.stroke();
      ctx.globalAlpha = 1;
    }

    function fins(ctx, run, pal) {
      ctx.fillStyle = pal.fin; ctx.strokeStyle = pal.finLine; ctx.lineWidth = Math.max(0.6, run[0].s);
      for (const p of run) {
        if (p.idx < 5 || p.idx > N * 0.9 || p.idx % 3) continue;
        const q = p.next; if (!q) continue;
        const [ax, ay] = edge(p, 0.96), [bx2, by2] = edge(q, 0.96);
        const h = p.w * (0.9 + 0.25 * Math.sin(p.idx * 0.7 + t * 2));
        const tx = bx2 + p.nx * h - p.dx * p.w * 0.9, ty = by2 + p.ny * h - p.dy * p.w * 0.9;
        ctx.beginPath(); ctx.moveTo(ax, ay);
        ctx.quadraticCurveTo(ax + p.nx * h * 0.9, ay + p.ny * h * 0.9, tx, ty);
        ctx.quadraticCurveTo(bx2 + p.nx * h * 0.25, by2 + p.ny * h * 0.25, bx2, by2);
        ctx.closePath(); ctx.fill(); ctx.stroke();
      }
    }

    function flame(ctx, x, y, ang, len, wid, col, line) {
      // a tuft of three tongues of flame pointing along ang
      for (let k = -1; k <= 1; k++) {
        const a = ang + k * 0.38, l = len * (k ? 0.75 : 1);
        const ex = x + Math.cos(a) * l, ey = y + Math.sin(a) * l;
        const cx = x + Math.cos(a - 0.5) * l * 0.55, cy = y + Math.sin(a - 0.5) * l * 0.55;
        const c2x = x + Math.cos(a + 0.5) * l * 0.45, c2y = y + Math.sin(a + 0.5) * l * 0.45;
        ctx.beginPath(); ctx.moveTo(x + Math.cos(a + 1.6) * wid, y + Math.sin(a + 1.6) * wid);
        ctx.quadraticCurveTo(cx, cy, ex, ey);
        ctx.quadraticCurveTo(c2x, c2y, x + Math.cos(a - 1.6) * wid, y + Math.sin(a - 1.6) * wid);
        ctx.closePath(); ctx.fillStyle = col; ctx.fill();
        if (line) { ctx.strokeStyle = line; ctx.lineWidth = 0.7; ctx.stroke(); }
      }
    }

    function leg(ctx, p, pal, phase, side) {
      // from the belly edge toward the ring, thigh angled back, forearm forward, three talons
      const [x0, y0] = edge(p, -0.75);
      const w = p.w;
      const sw = Math.sin(t * 2.6 + phase) * 0.35;
      const inx = -p.nx, iny = -p.ny;                  // toward the ring
      const a1 = Math.atan2(iny, inx) + side * (0.55 + sw) * 1;
      const kx = x0 + Math.cos(a1) * w * 1.5, ky = y0 + Math.sin(a1) * w * 1.5;
      const a2 = Math.atan2(p.dy, p.dx) * 0.5 + Math.atan2(iny, inx) * 0.5 - side * sw * 0.6;
      const fx2 = kx + Math.cos(a2) * w * 1.25, fy2 = ky + Math.sin(a2) * w * 1.25;
      ctx.lineCap = 'round'; ctx.lineJoin = 'round';
      ctx.strokeStyle = pal.line; ctx.lineWidth = w * 0.78;
      ctx.beginPath(); ctx.moveTo(x0, y0); ctx.lineTo(kx, ky); ctx.lineTo(fx2, fy2); ctx.stroke();
      ctx.strokeStyle = pal.body; ctx.lineWidth = w * 0.56; ctx.stroke();
      flame(ctx, kx, ky, Math.atan2(-p.dy, -p.dx), w * 1.1, w * 0.18, pal.fin);
      ctx.strokeStyle = pal.horn; ctx.lineWidth = Math.max(1, w * 0.16);
      for (let k = -1; k <= 1; k++) {
        const a = a2 + k * 0.55;
        ctx.beginPath(); ctx.moveTo(fx2, fy2);
        ctx.quadraticCurveTo(fx2 + Math.cos(a) * w * 0.55, fy2 + Math.sin(a) * w * 0.55,
                             fx2 + Math.cos(a + 0.7) * w * 0.7, fy2 + Math.sin(a + 0.7) * w * 0.7);
        ctx.stroke();
      }
      ctx.lineCap = 'butt';
    }

    function tail(ctx, p, pal) {
      const ang = Math.atan2(-p.dy, -p.dx);
      const w = Math.max(p.w * 5, 6 * p.s);
      for (let k = 0; k < 3; k++) flame(ctx, p.x, p.y, ang + (k - 1) * 0.5 + Math.sin(t * 2 + k) * 0.15,
                                        w * (k === 1 ? 1.25 : 0.95), w * 0.12, pal.mane[k], pal.finLine);
    }

    function head(ctx, p, pal, mouth, d) {
      const L = p.w * 3.5 / Math.max(0.2, width(0)) * 0.98;
      const ang = Math.atan2(p.dy, p.dx);
      ctx.save();
      ctx.translate(p.x, p.y);
      ctx.rotate(ang);
      // local +y must point to the dragon's back (away from the ring)
      const uy = { x: -Math.sin(ang), y: Math.cos(ang) };
      const flip = (uy.x * p.nx + uy.y * p.ny) < 0 ? -1 : 1;
      ctx.scale(L, L * flip);
      ctx.lineJoin = 'round';
      const lw = 1.2 / L;

      // mane: flames streaming back along the neck
      for (let k = 0; k < 6; k++) {
        const yy = 0.05 + k * 0.07, xx = 0.05 - k * 0.03;
        const sway = Math.sin(t * 2.4 + k + d.wob) * 0.08;
        ctx.beginPath(); ctx.moveTo(xx + 0.12, yy - 0.06);
        ctx.bezierCurveTo(xx - 0.2, yy + 0.18 + sway, xx - 0.5, yy + 0.1 - sway, xx - 0.78 - k * 0.04, yy + 0.22 + sway);
        ctx.bezierCurveTo(xx - 0.46, yy - 0.04, xx - 0.2, yy - 0.08, xx + 0.12, yy - 0.06);
        ctx.fillStyle = pal.mane[k % 3]; ctx.fill();
      }
      // horns: antlers swept back
      for (const [ox, oy, sc] of [[0.12, 0.34, 1], [0.22, 0.32, 0.82]]) {
        ctx.beginPath(); ctx.moveTo(ox, oy);
        ctx.bezierCurveTo(ox - 0.12 * sc, oy + 0.24 * sc, ox - 0.4 * sc, oy + 0.32 * sc, ox - 0.62 * sc, oy + 0.48 * sc);
        ctx.moveTo(ox - 0.3 * sc, oy + 0.27 * sc);
        ctx.quadraticCurveTo(ox - 0.3 * sc, oy + 0.42 * sc, ox - 0.22 * sc, oy + 0.56 * sc);
        ctx.strokeStyle = pal.line; ctx.lineWidth = 0.075 * sc; ctx.lineCap = 'round'; ctx.stroke();
        ctx.strokeStyle = pal.horn; ctx.lineWidth = 0.05 * sc; ctx.stroke();
      }
      // lower jaw, hinged behind the mouth corner
      ctx.save();
      ctx.translate(0.14, -0.02); ctx.rotate(-mouth); ctx.translate(-0.14, 0.02);
      ctx.beginPath();
      ctx.moveTo(0.1, -0.03); ctx.lineTo(0.82, -0.05);
      ctx.quadraticCurveTo(0.9, -0.07, 0.84, -0.13);
      ctx.quadraticCurveTo(0.55, -0.2, 0.12, -0.19);
      ctx.quadraticCurveTo(0.0, -0.16, 0.1, -0.03);
      ctx.fillStyle = pal.belly; ctx.fill(); ctx.strokeStyle = pal.line; ctx.lineWidth = lw; ctx.stroke();
      ctx.fillStyle = '#FFFBEF';
      for (const tx of [0.42, 0.58, 0.72]) { ctx.beginPath(); ctx.moveTo(tx, -0.05); ctx.lineTo(tx + 0.035, 0.0); ctx.lineTo(tx + 0.07, -0.05); ctx.fill(); }
      // beard
      for (let k = 0; k < 3; k++) {
        const bx3 = 0.16 + k * 0.1, sway = Math.sin(t * 2 + k) * 0.05;
        ctx.beginPath(); ctx.moveTo(bx3 + 0.06, -0.17);
        ctx.quadraticCurveTo(bx3 - 0.05, -0.3 + sway, bx3 - 0.2, -0.42 + sway);
        ctx.quadraticCurveTo(bx3 - 0.02, -0.3, bx3 - 0.03, -0.17);
        ctx.fillStyle = pal.mane[(k + 1) % 3]; ctx.fill();
      }
      ctx.restore();
      // tongue
      ctx.beginPath(); ctx.moveTo(0.3, -0.06);
      ctx.quadraticCurveTo(0.75, -0.1 - mouth * 0.6, 1.08, -0.02 + Math.sin(t * 5) * 0.03);
      ctx.strokeStyle = '#C7332B'; ctx.lineWidth = 0.035; ctx.lineCap = 'round'; ctx.stroke();
      // skull and upper jaw
      ctx.beginPath();
      ctx.moveTo(-0.12, 0.3);
      ctx.quadraticCurveTo(0.08, 0.5, 0.3, 0.4);
      ctx.quadraticCurveTo(0.45, 0.33, 0.6, 0.25);
      ctx.quadraticCurveTo(0.8, 0.22, 0.92, 0.3);
      ctx.quadraticCurveTo(1.05, 0.31, 1.05, 0.16);
      ctx.quadraticCurveTo(1.04, 0.03, 0.92, 0.01);
      ctx.lineTo(0.42, -0.01);
      ctx.quadraticCurveTo(0.2, 0.0, 0.06, -0.08);
      ctx.quadraticCurveTo(-0.06, -0.14, -0.14, -0.08);
      ctx.closePath();
      ctx.fillStyle = pal.body; ctx.fill();
      ctx.save(); ctx.clip();
      ctx.beginPath(); ctx.ellipse(0.35, 0.42, 0.5, 0.16, -0.25, 0, TAU); ctx.fillStyle = pal.back; ctx.globalAlpha = 0.5; ctx.fill();
      ctx.beginPath(); ctx.ellipse(0.55, 0.02, 0.5, 0.07, 0, 0, TAU); ctx.fillStyle = pal.belly; ctx.globalAlpha = 0.9; ctx.fill();
      ctx.restore();
      ctx.strokeStyle = pal.line; ctx.lineWidth = lw * 1.2; ctx.stroke();
      // upper teeth and a fang
      ctx.fillStyle = '#FFFBEF';
      for (const tx of [0.48, 0.64, 0.8]) { ctx.beginPath(); ctx.moveTo(tx, 0.0); ctx.lineTo(tx + 0.035, -0.055); ctx.lineTo(tx + 0.07, 0.0); ctx.fill(); }
      ctx.beginPath(); ctx.moveTo(0.86, 0.01); ctx.quadraticCurveTo(0.9, -0.09, 0.87, -0.12); ctx.lineTo(0.92, 0.01); ctx.fill();
      // nostril curl and nose ridge
      ctx.beginPath(); ctx.arc(0.97, 0.2, 0.035, 0.2, 4.6); ctx.strokeStyle = pal.line; ctx.lineWidth = lw; ctx.stroke();
      ctx.beginPath(); ctx.moveTo(0.62, 0.27); ctx.quadraticCurveTo(0.74, 0.3, 0.84, 0.27); ctx.stroke();
      // brow flame and the eye
      ctx.beginPath(); ctx.moveTo(0.22, 0.3);
      ctx.quadraticCurveTo(0.36, 0.48, 0.58, 0.36); ctx.quadraticCurveTo(0.42, 0.38, 0.22, 0.3);
      ctx.fillStyle = pal.fin; ctx.fill();
      ctx.beginPath(); ctx.ellipse(0.42, 0.23, 0.075, 0.058, -0.2, 0, TAU);
      ctx.fillStyle = pal.eye; ctx.fill(); ctx.strokeStyle = pal.line; ctx.lineWidth = lw; ctx.stroke();
      ctx.beginPath(); ctx.arc(0.445, 0.225, 0.034, 0, TAU); ctx.fillStyle = '#1A0E08'; ctx.fill();
      ctx.beginPath(); ctx.arc(0.455, 0.235, 0.011, 0, TAU); ctx.fillStyle = '#FFFFFF'; ctx.fill();
      // whiskers: long barbels trailing back
      ctx.lineCap = 'round';
      for (const [sx, sy, ph] of [[0.95, 0.07, 0], [0.9, 0.02, 1.7]]) {
        const a = Math.sin(t * 1.9 + ph + d.wob), b = Math.cos(t * 1.4 + ph);
        ctx.beginPath(); ctx.moveTo(sx, sy);
        ctx.bezierCurveTo(1.35, 0.1 + a * 0.12, 0.9, 0.62 + b * 0.12, 0.2, 0.58 + a * 0.2);
        ctx.quadraticCurveTo(-0.4, 0.55 + b * 0.25, -0.95, 0.8 + a * 0.2);
        ctx.strokeStyle = pal.whisker; ctx.lineWidth = 0.022; ctx.stroke();
      }
      ctx.restore();
    }

    function cloud(ctx, c) {
      const s = c.s * 46;
      ctx.save(); ctx.translate(c.x, c.y); ctx.scale(c.flip, 1); ctx.globalAlpha = c.a;
      ctx.strokeStyle = '#F2CD84'; ctx.fillStyle = 'rgba(242,205,132,0.07)'; ctx.lineWidth = 1.3;
      const curls = [[-1.25, 0, 0.62], [0, -0.32, 0.92], [1.2, 0.02, 0.6]];
      ctx.beginPath();
      ctx.moveTo(-1.9 * s, 0.5 * s);
      ctx.arc(-1.25 * s, 0.1 * s, 0.62 * s, Math.PI * 0.85, Math.PI * 1.85);
      ctx.arc(0, -0.32 * s, 0.92 * s, Math.PI * 1.05, Math.PI * 1.95);
      ctx.arc(1.2 * s, 0.02 * s, 0.6 * s, Math.PI * 1.2, Math.PI * 2.15);
      ctx.quadraticCurveTo(1.4 * s, 0.62 * s, 0.6 * s, 0.56 * s);
      ctx.lineTo(-1.9 * s, 0.5 * s);
      ctx.fill(); ctx.stroke();
      for (const [x, y, r] of curls) {            // a spiral inside each puff
        ctx.beginPath();
        for (let k = 0; k <= 44; k++) {
          const a = Math.PI * 1.45 + k / 44 * TAU * 1.15, rr = r * s * (0.78 - 0.62 * k / 44);
          const px = x * s + Math.cos(a) * rr, py = y * s + 0.08 * s + Math.sin(a) * rr;
          k ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
        }
        ctx.stroke();
      }
      ctx.beginPath();                             // the tail, curling at its end
      ctx.moveTo(-1.9 * s, 0.5 * s);
      ctx.bezierCurveTo(-2.8 * s, 0.52 * s, -3.2 * s, 1.0 * s, -3.9 * s, 0.7 * s);
      ctx.arc(-3.75 * s, 0.5 * s, 0.24 * s, Math.PI * 0.7, Math.PI * 2.3);
      ctx.stroke();
      ctx.restore();
    }

    function pearl(ctx, ring) {
      const x = ring.cx, y = ring.cy - ring.r * (1 - 0.6 * pull) - ring.r * 0.02 + Math.sin(t * 1.3) * 4;
      const r = Math.max(7, ring.r * 0.045) * (1 + 0.6 * pull);
      const g = ctx.createRadialGradient(x, y, 0, x, y, r * 5);
      g.addColorStop(0, 'rgba(255,240,200,0.55)'); g.addColorStop(0.3, 'rgba(255,200,120,0.18)'); g.addColorStop(1, 'rgba(255,190,110,0)');
      ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, r * 5, 0, TAU); ctx.fill();
      const g2 = ctx.createRadialGradient(x - r * 0.35, y - r * 0.35, r * 0.1, x, y, r);
      g2.addColorStop(0, '#FFFDF4'); g2.addColorStop(0.6, '#F6E0B0'); g2.addColorStop(1, '#D9A85A');
      ctx.fillStyle = g2; ctx.beginPath(); ctx.arc(x, y, r, 0, TAU); ctx.fill();
      // the pearl's flames
      for (let k = 0; k < 5; k++) {
        const a = -Math.PI / 2 + (k - 2) * 0.5 + Math.sin(t * 3 + k) * 0.12;
        flame(ctx, x + Math.cos(a) * r * 0.8, y + Math.sin(a) * r * 0.8, a, r * (1.2 + 0.3 * Math.sin(t * 4 + k)),
              r * 0.22, 'rgba(255,190,96,0.55)');
      }
    }

    // ── one frame ───────────────────────────────────────────────────────────────────────────────────────────────
    function frame() {
      const ring = opts.ring();
      bx.clearRect(0, 0, W, H); fx.clearRect(0, 0, W, H);
      // gold dust
      bx.fillStyle = '#F7D58E';
      for (const p of dust) {
        const a = 0.25 + 0.35 * Math.sin(t * 1.2 + p.p);
        bx.globalAlpha = Math.max(0, a); bx.beginPath();
        bx.arc(p.x * W, ((p.y - t * p.v) % 1 + 1) % 1 * H, p.r, 0, TAU); bx.fill();
      }
      bx.globalAlpha = 1;
      for (const c of clouds) cloud(bx, c);
      pearl(bx, ring);

      const mouth = 0.16 + 0.08 * Math.sin(t * 1.7);
      for (const d of dragons) {
        const { pts } = spine(d, ring);
        pts.forEach((p, i) => { p.idx = i; p.next = pts[i + 1]; });
        // split into runs behind (z < 0) and in front of the ring's plane
        const runs = [];
        let cur = null;
        for (const p of pts) {
          const side = p.z < 0 ? 'b' : 'f';
          if (!cur || cur.side !== side) { if (cur) cur.pts.push(p); cur = { side, pts: [p] }; runs.push(cur); }
          else cur.pts.push(p);
        }
        // tail first, so the head lies on top
        for (const run of runs.slice().reverse()) {
          const ctx = run.side === 'b' ? bx : fx;
          const legs = run.pts.filter(p => p.idx === Math.round(N * 0.16) || p.idx === Math.round(N * 0.5));
          for (const p of legs) leg(ctx, p, d.pal, p.idx, 1);
          fins(ctx, run.pts, d.pal);
          body(ctx, run.pts, d.pal);
          for (const p of legs) leg(ctx, p, d.pal, p.idx + 1.5, -1);
          if (run.pts[run.pts.length - 1].idx === N) tail(ctx, pts[N], d.pal);
        }
        head(pts[0].z < 0 ? bx : fx, pts[0], d.pal, mouth, d);
      }
      if (burstAt >= 0) {                           // the gate opens: a ring of light
        const k = Math.min(1, (t - burstAt) / 1.4);
        const g = fx.createRadialGradient(ring.cx, ring.cy, 0, ring.cx, ring.cy, ring.r * (0.3 + k * 2.4));
        g.addColorStop(0, `rgba(255,236,190,${0.75 * (1 - k)})`); g.addColorStop(1, 'rgba(255,220,160,0)');
        fx.fillStyle = g; fx.fillRect(0, 0, W, H);
      }
    }

    function tick(now) {
      const dt = Math.min(0.05, (now - (last || now)) / 1000); last = now;
      t += dt;
      for (const d of dragons) d.th += d.dir * dt * (0.21 + spin) * speed;
      for (const c of clouds) { c.x += c.v * dt * c.flip * -1; if (c.x < -260) c.x = W + 220; if (c.x > W + 260) c.x = -220; }
      if (burstAt >= 0) { spin = Math.min(2.6, spin + dt * 2.4); pull = Math.min(1, pull + dt * 0.7); }
      frame();
      if (running) raf = requestAnimationFrame(tick);
    }

    function start() {
      if (running || reduced) { if (reduced) frame(); return; }
      running = true; last = 0; raf = requestAnimationFrame(tick);
    }
    function stop() { running = false; cancelAnimationFrame(raf); }
    function burst() { burstAt = t; if (reduced) { pull = 0.5; frame(); } }

    window.addEventListener('resize', resize);
    resize();
    return { start, stop, burst, resize, frame, set speed(v) { speed = v; } };
  }

  return { create };
})();
