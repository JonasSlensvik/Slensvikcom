/* sun-gl.js — a company that is worth what it owns, as a planet system (1 Jan 2027; used by holding-sun.js, which writes the words and the panels, and by the gallery holding-suns.js).
   Plain WebGL 2, no library. What is measured is exact, all on one scale of kroner to square pixels:
     the sun         what the whole company costs at today's share price          the red star   what it owes
     the planets     what it owns, each as large as its last price                the gold ring  what is left for the owners when the debt is paid, drawn round the sun
     the lit part    what the share price and the debt pay for: lit area = sun + red star, always. The lit fraction of a disc is exact, as with the moon
     the distance    how old the price tag is (ORBIT), the dashed orbit farthest out is for what nobody has put a price on
   The place on the orbit, the surfaces, the stars and the slow turning are scenery.
     SunGL.orbit(age) → 0–1     SunGL.place(items, view) → angles that keep discs, names and panels apart     SunGL.system(document, geometry), SunGL.years(record, …) → a whole scene
     SunGL.stage(canvas) → { draw(state), size(w, h, dpr), sync(), lost, gl } or null without WebGL 2     SunGL.flat(canvas) → the same on a plain canvas */
(function () {
  'use strict';
  const clamp = (x, a, b) => Math.max(a, Math.min(b, x)), mix = (a, b, t) => a + (b - a) * t, TAU = Math.PI * 2;
  const seedOf = (s) => { let h = 2166136261; for (const c of s) h = Math.imul(h ^ c.charCodeAt(0), 16777619); return (h >>> 0) / 4294967296; };
  /* a surface: [number in the shader, dark, light, night lights or glow] */
  const KIND = { lava: [0, '#2a1610', '#7c3c1c', '#ff7a1e'], ocean: [1, '#0c3566', '#2f7fb4', '#dff2ff'], grid: [2, '#1b1440', '#5346a6', '#b9a4ff'], tech: [3, '#163a78', '#5fa6e6', '#9fe0ff'], ember: [4, '#8c2f17', '#f0954a', '#ffb070'], steel: [5, '#4a5664', '#9aaabb', '#dfeaf5'], city: [6, '#8a7350', '#d9c195', '#ffcf7a'], rust: [7, '#6b2f1c', '#c26f45', '#ffb58a'], ice: [8, '#7fa9c6', '#eaf6ff', '#bfe6ff'],
    gold: [9, '#9a6a14', '#ffd676', '#fff0bd'], silver: [10, '#70808f', '#d5dee6', '#ffffff'], salmon: [11, '#c5573f', '#ffc2a6', '#ffe0d0'], teal: [12, '#0c5557', '#58bdb0', '#b6fff0'], green: [13, '#2f5c2c', '#b2c86d', '#e6ffb0'], night: [14, '#101a38', '#2c4174', '#ffd08a'], rock: [15, '#4d4945', '#a59c90', '#d9cfc2'] };
  const rgb = (h) => [1, 3, 5].map((i) => parseInt(h.slice(i, i + 2), 16) / 255);
  /* how far out a price tag of a given age goes: 0 today, 1 after two and a half years, on a scale where the first months count most */
  const orbit = (age) => age == null ? 1.16 : clamp(Math.log1p(age / 45) / Math.log1p(912 / 45), 0, 1.06);

  /* ── places on the orbits: nothing on top of anything else ──
     items: { k, r, a, lw, lh, fix: an angle that is given }   view: { w, h, cx, cy, tilt, sun, star: {x, y, r}, blocks: [[x0, y0, x1, y1]] } → Map k → { th, x, y, side } */
  function place(items, v, quick) {
    const L = [...items].sort((p, q) => q.r - p.r), at = new Map(), pos = (o, th) => [v.cx + o.a * Math.cos(th), v.cy + o.a * v.tilt * Math.sin(th)], hit = (x, y, r, b) => { const dx = Math.max(b[0] - x, 0, x - b[2]), dy = Math.max(b[1] - y, 0, y - b[3]); return r - Math.hypot(dx, dy); }, over = (p, q) => Math.max(0, Math.min(p[2], q[2]) - Math.max(p[0], q[0])) * Math.max(0, Math.min(p[3], q[3]) - Math.max(p[1], q[1]));
    const box = (o, x, y, s) => s === 2 ? [x + o.r + 5, y - o.lh / 2, x + o.r + 5 + o.lw, y + o.lh / 2] : s === 3 ? [x - o.r - 5 - o.lw, y - o.lh / 2, x - o.r - 5, y + o.lh / 2] : [x - o.lw / 2, s ? y + o.r + 4 : y - o.r - 4 - o.lh, x + o.lw / 2, s ? y + o.r + 4 + o.lh : y - o.r - 4];
    const cost = (o, th, s) => {
      const [x, y] = pos(o, th); let c = 0; const out = Math.max(0, o.r + 4 - x) + Math.max(0, x + o.r + 4 - v.w) + Math.max(0, o.r + 4 - y) + Math.max(0, y + o.r + 4 - v.h); c += out * 9;
      c += Math.max(0, v.sun + o.r + 9 - Math.hypot(x - v.cx, y - v.cy)) * 14; if (v.star) c += Math.max(0, v.star.r + o.r + 7 - Math.hypot(x - v.star.x, y - v.star.y)) * 14; for (const b of v.blocks) c += Math.max(0, hit(x, y, o.r + 7, b)) * 9;
      const mine = o.lw ? box(o, x, y, s) : null; if (mine) { c += over(mine, [v.cx - v.sun * .8, v.cy - v.sun * .8, v.cx + v.sun * .8, v.cy + v.sun * .8]) * .06; if (v.star) c += Math.max(0, hit(v.star.x, v.star.y, v.star.r, mine)) * 2; for (const b of v.blocks) c += over(mine, b) * .05; c += (Math.max(0, 4 - mine[0]) + Math.max(0, mine[2] - v.w + 4) + Math.max(0, 4 - mine[1]) + Math.max(0, mine[3] - v.h + 4)) * 6; if (s > 1) c += 2.5; }
      for (const [k, q] of at) { if (k === o.k) continue; const d = Math.hypot(x - q.x, y - q.y), need = o.r + q.o.r + 8; c += Math.max(0, need - d) * 16 + 900 / Math.max(30, d - o.r - q.o.r); if (mine) { c += Math.max(0, hit(q.x, q.y, q.o.r + 2, mine)) * 5; if (q.box) c += over(mine, q.box) * .07; } if (q.box) c += Math.max(0, hit(x, y, o.r + 2, q.box)) * 5; }
      return c + .8 * Math.abs(Math.sin(th)) * (o.r / 20);
    };
    const settle = (o, n) => { let best = Infinity, B = null; if (o.fix != null) n = 1; for (let i = 0; i < n; i++) { const th = o.fix != null ? o.fix : i / n * TAU + .001; for (const s of o.lw ? [0, 1, 2, 3] : [0]) { const c = cost(o, th, s); if (c < best) { best = c; B = [th, s]; } } } const [x, y] = pos(o, B[0]); at.set(o.k, { o, th: B[0], x, y, side: B[1], box: o.lw ? box(o, x, y, B[1]) : null, cost: best }); };
    for (const o of L) settle(o, quick ? 30 : 72); for (let p = 0; p < (quick ? 1 : 2); p++) for (const o of L) settle(o, quick ? 36 : 96); return at;
  }

  /* ── a whole scene: how large the discs are, where the sun stands on the screen, how near we are, and a place for every planet ──
     d: the document   o: { id, W, H, f: the free piece of sky [x0, y0, x1, y1], phone, tilt, s: px for the root of a million kroner, blocks: panels, words: panels that must not be covered, title: the name's box, focus, big, tag(b) → the small line under a name }
     → { k, z, sx, sy, star: [x, y] in system units, lay: places on the screen, items } */
  const wide = (n, v) => Math.max(n.length * 7.3, v.length * 7.1) + 10;
  /* a name in two lines, as even as its words allow */
  const halves = (s) => { const w = s.split(' '); let b = null; for (let i = 1; i < w.length; i++) { const q = [w.slice(0, i).join(' '), w.slice(i).join(' ')], m = Math.max(q[0].length, q[1].length); if (!b || m < b[2]) b = [q[0], q[1], m]; } return b; };
  /* does a name with its small line go inside a disc of this radius: 0 no, 1 on one line, 2 on two */
  const fits = (n, v, r) => { if (r > 36 && wide(n, v) * .5 < r * .94) return 1; const h = r > 42 ? halves(n) : null; return h && Math.max(h[2] * 7.5, v.length * 7.1) * .5 < r * .86 ? 2 : 0; };
  function system(d, o) {
    const f = o.f, w = f[2] - f[0], h = f[3] - f[1], total = d.a1 + d.a2, far = o.id === 'pull', k = far ? .68 : 1, R = (v) => k * o.s * Math.sqrt(Math.max(0, v)), sr = R(d.cap), dr = R(d.debt), inner = Math.max(...d.bodies.filter((b) => b.age === 0).map((b) => R(b.val)), 6);
    const a0 = far ? Math.max(sr + inner + w * .10, w * .40) : Math.max(sr + inner + 13, w * .235), a1 = Math.max(a0 * (far ? 1.14 : 1.42), w * .5 - (o.phone ? 16 : 30)), a = (x) => a0 + (a1 - a0) * orbit(x) / 1.06, gap = sr + dr + 9, most = o.phone ? 5 : 9, mid = (f[0] + f[2]) / 2;
    const at = (V, fix, quick) => {
      let n = 0; const z = V.z, star = V.star ? { x: V.sx + V.star[0] * z, y: V.sy + V.star[1] * z, r: dr * z } : null, items = d.bodies.filter((b) => b.val > 0).map((b) => { const talk = o.id === 'age' ? b.age !== 0 || b === o.big : o.id === 'pull' ? b.b === 'listed' : true, on = talk && n++ < most && b.val > .012 * total, r = Math.max(1.6, R(b.val)) * z, tag = o.tag(b); return { k: b.k, r, a: a(b.age) * z, lw: on && !fits(b.n, tag, r) ? wide(b.n, tag) : 0, lh: 33, on, fix: fix && fix[b.k] }; });
      V.lay = place(items, { w: o.W, h: o.H, cx: V.sx, cy: V.sy, tilt: o.tilt, sun: sr * z, star, blocks: o.blocks }, quick); V.items = new Map(items.map((i) => [i.k, i])); return V;
    };
    const fr = o.focus ? R(o.focus.val) : 0; if (o.id !== 'light' || fr < 5) return at({ k, z: 1, sx: mid, sy: f[1] + h * .5, star: dr > 2 ? [-gap * .82, gap * .57] : null });
    /* the light: the largest thing that isn't paid for comes to the front, below the sun. Several distances and both sides are tried; the best is the nearest one with nothing on top of it and no large disc on the words */
    const A = a(o.focus.age), deep = (x, y, r) => Math.max(0, ...o.words.map((b) => r - Math.hypot(Math.max(b[0] - x, 0, x - b[2]), Math.max(b[1] - y, 0, y - b[3])))); let th = Math.PI / 2; while (th > .05 && Math.hypot(A * Math.cos(th), A * o.tilt * Math.sin(th)) < sr + fr + 12) th -= .02;
    const X = A * Math.cos(th), Y = A * o.tilt * Math.sin(th), low = Math.max(Y + fr, sr * .8), top = clamp(Math.min(h / (sr * .74 + low + 8), w * .44 / fr, w * .70 / sr, o.W * .96 / (sr + Math.abs(X) + fr + 10)), 1, 2.7), C = [];
    const judge = (c) => {
      const F = c.V.lay.get(o.focus.k); let bad = Math.max(0, deep(c.V.sx, c.V.sy, sr * c.V.z) - 6) * 1.6 + c.star * .8 + Math.max(0, deep(F.x, F.y, F.o.r) - 4) * 2;
      for (const [key, q] of c.V.lay) { const r = q.o.r; if (r > 9) bad += Math.max(0, Math.max(r - q.x, q.x + r - o.W, r - q.y, q.y + r - o.H) - .4 * r) * 1.2; if (key === o.focus.k) continue; bad += Math.max(0, r + F.o.r + 2 - Math.hypot(q.x - F.x, q.y - F.y)) * (r > 9 ? 3 : 1); if (r > 13) bad += Math.max(0, deep(q.x, q.y, r) - 7) * Math.min(1, r / 50); }
      c.score = 150 * Math.log(c.c) - bad; return c;
    };
    for (const side of Math.abs(X) < 4 ? [1] : [1, -1]) for (const c of [1, .93, .86, .79, .72, .66, .6]) {
      const z = top * c; if (z < 1 && c < 1) break; const T = (sr + low) * z + 8, V = { k, z, sx: mid - side * X * z * .5, sy: T <= h ? f[1] + (h - T) / 2 + sr * z : f[3] - 8 - low * z, star: null }; let star = 0;
      if (dr > 2) { let m = Infinity; for (const g of [-30, -18, -6, 8, 22, -42, 198, 186, 172, 210]) { const u = g * Math.PI / 180, x = V.sx + gap * z * Math.cos(u), y = V.sy + gap * z * Math.sin(u), r = dr * z + 6, q = Math.max(0, r + 2 - y) + Math.max(0, r - x) + Math.max(0, x + r - o.W) + deep(x, y, r) + (g > 90 ? 4 : 0); if (q < m - .5) { m = q; V.star = [gap * Math.cos(u), gap * Math.sin(u)]; } } star = m; }
      const fix = { [o.focus.k]: side > 0 ? th : Math.PI - th }; at(V, fix, true); C.push(judge({ V, c, star, fix }));
    }
    return C.sort((p, q) => q.score - p.score).slice(0, 3).map((c) => { at(c.V, c.fix); return judge(c); }).sort((p, q) => q.score - p.score)[0].V;      // a quick look at all of them, a careful one at the best three
  }
  /* the same system through the years: every holding keeps one place, with room for the largest it has been; `cap(p)` is what the company cost at that point */
  function years(rec, cap, now, o) {
    const f = o.f, w = f[2] - f[0], h = f[3] - f[1], R = (v) => o.s * Math.sqrt(Math.max(0, v)), hi = {}; for (const p of rec.pts) for (const q in p[5]) hi[q] = Math.max(hi[q] || 0, p[5][q]); const K = Object.keys(hi).sort((x, y) => hi[y] - hi[x]), st = R(Math.max(...rec.pts.map((p) => p[3] - p[4]))), sm = R(Math.max(...rec.pts.map(cap), now)), gap = sm + st + 9;
    const a0 = Math.max(sm + R(hi[K[0]]) + 12, w * .24), a1 = Math.max(a0 * 1.42, w * .5 - (o.phone ? 16 : 30)), items = K.map((q, i) => ({ k: 't:' + q, r: Math.max(1.6, R(hi[q])), a: K.length < 3 ? a0 : [a0, a0 + (a1 - a0) * .5, Math.max(a0, a1 * .96)][i % 3], lw: o.phone && i > 5 ? 0 : wide(rec.names[q][0], 'NOK 99.9 bn'), lh: 33, on: !(o.phone && i > 5) })), V = { k: 1, z: 1, sx: (f[0] + f[2]) / 2, sy: f[1] + h * .5, star: st > 1 ? [-gap * .82, gap * .57] : null, items: new Map(items.map((i) => [i.k, i])) };
    V.lay = place(items, { w: o.W, h: o.H, cx: V.sx, cy: V.sy, tilt: o.tilt, sun: sm, star: V.star ? { x: V.sx + V.star[0], y: V.sy + V.star[1], r: st } : null, blocks: o.blocks }); return V;
  }

  const VS = `#version 300 es
  layout(location=0) in vec2 q; layout(location=1) in vec4 c; layout(location=2) in vec4 l; layout(location=3) in vec4 s; layout(location=4) in vec3 d; layout(location=5) in vec3 h; layout(location=6) in vec3 e;
  uniform vec2 res; out vec2 p; flat out vec4 L, S; flat out vec3 D, H_, E; flat out float R;
  void main() { p = q * c.w; L = l; S = s; D = d; H_ = h; E = e; R = c.z; vec2 x = (c.xy + q * c.w * c.z) / res * 2. - 1.; gl_Position = vec4(x.x, -x.y, 0., 1.); }`;
  const NOISE = `
  float h3(vec3 p) { p = fract(p * .3183099 + .1); p *= 17.; return fract(p.x * p.y * p.z * (p.x + p.y + p.z)); }
  float n3(vec3 x) { vec3 i = floor(x), f = fract(x); f = f * f * (3. - 2. * f); return mix(mix(mix(h3(i), h3(i + vec3(1,0,0)), f.x), mix(h3(i + vec3(0,1,0)), h3(i + vec3(1,1,0)), f.x), f.y), mix(mix(h3(i + vec3(0,0,1)), h3(i + vec3(1,0,1)), f.x), mix(h3(i + vec3(0,1,1)), h3(i + vec3(1,1,1)), f.x), f.y), f.z); }
  float fbm(vec3 p) { float a = .5, v = 0.; for (int i = 0; i < 5; i++) { v += a * n3(p); p = p * 2.03 + vec3(1.7, 9.2, 3.1); a *= .5; } return v; }
  float ridge(vec3 p) { float a = .5, v = 0.; for (int i = 0; i < 4; i++) { v += a * (1. - abs(2. * n3(p) - 1.)); p = p * 2.1 + 3.7; a *= .5; } return v; }`;
  const FS = `#version 300 es
  precision highp float; in vec2 p; flat in vec4 L, S; flat in vec3 D, H_, E; flat in float R; out vec4 o; uniform float t; ${NOISE}
  /* L: direction to the sun (2), lit fraction, strength · S: kind, seed, turn, what (0 planet, 1 sun, 2 red star) */
  vec3 surf(vec3 n, out vec3 em) {
    int k = int(S.x + .5); float sd = S.y * 40.; vec3 q = n * 2.2 + sd; em = vec3(0.); float lat = asin(clamp(n.y, -1., 1.)), lon = atan(n.z, n.x), f = fbm(q * 1.3), m = f;
    if (k == 0) { float v = ridge(q * 1.15 + f), w = smoothstep(.66, .80, v); em = E * w * (1.2 + .5 * sin(t * .5 + sd)); return mix(D, H_, smoothstep(.3, .75, f)) * (1. - .6 * w); }
    if (k == 1) { float land = smoothstep(.54, .58, fbm(q * .9 + 4.)), c = smoothstep(.48, .74, fbm(vec3(q.x * 1.4, q.y * 2.6, q.z * 1.4) + vec3(t * .012, 0., 0.) + 11.)); vec3 b = mix(mix(D, H_, smoothstep(.3, .7, f)), vec3(.25, .33, .20), land * .8); return mix(b, E, c * .85); }
    if (k == 2) { vec2 g = vec2(lon * 9., lat * 11.), c = abs(fract(g) - .5), i = floor(g); float line = smoothstep(.455, .5, max(c.x, c.y)) * .35, on = step(.38, h3(vec3(i, sd))), lamp = on * smoothstep(.34, .05, length(fract(g) - .5)) * (.55 + .45 * sin(t * (.6 + h3(vec3(i.yx, 2.))) + i.x * 2.)); em = E * (line * .55 + lamp * .95) * smoothstep(1.35, 1.05, abs(lat)); return mix(D, H_, smoothstep(.3, .75, f)); }
    if (k == 3) { float b = .5 + .5 * sin(lat * 15. + 3.2 * fbm(q * 1.1) + sd); em = E * .22 * smoothstep(.96, 1., sin(lat * 32. + 2. * f)); return mix(D, H_, b * .8 + .2 * f); }
    if (k == 4 || k == 11 || k == 12 || k == 13) { float w = fbm(vec3(q.x, q.y * 2.6, q.z) + 1.4 * f), b = .5 + .5 * sin(lat * (k == 4 ? 12. : 8.) + 5. * w + sd); return mix(D, H_, smoothstep(.1, .9, b * .7 + .5 * (w - .25))); }
    if (k == 5 || k == 10) { float b = .5 + .5 * sin(lat * 19. + 1.3 * f + sd), pa = step(.5, h3(floor(vec3(lon * 5., lat * 7., sd)))); return mix(D, H_, b * .45 + .3 * pa + .3 * f); }
    if (k == 6) { vec2 g = vec2(lon * 11., lat * 13.); float u = smoothstep(.44, .62, fbm(q * 1.2 + 7.)), lamp = u * step(.42, h3(vec3(floor(g), sd))) * smoothstep(.42, .1, length(fract(g) - .5)); em = E * lamp * .55; return mix(D, H_, smoothstep(.3, .7, f)) * (1. - .28 * u); }
    if (k == 7) { float w = smoothstep(.42, .62, fbm(q * .9 + 2.)), cap = smoothstep(1.18, 1.3, abs(lat + .1 * f)); return mix(mix(D, H_, w * .8 + .3 * f), vec3(.93, .90, .86), cap); }
    if (k == 8) { float w = smoothstep(.72, .84, ridge(q * 1.2)); return mix(mix(D, H_, smoothstep(.25, .65, f)), vec3(.34, .58, .78), w * .7); }
    if (k == 9) { float b = .5 + .5 * sin(lat * 24. + 2.5 * f); return mix(D, H_, .35 + .5 * b * f + .3 * f); }
    if (k == 14) { vec2 g = vec2(lon * 8., lat * 10.); float lamp = step(.6, h3(vec3(floor(g), sd))) * smoothstep(.36, .05, length(fract(g) - .5)); em = E * lamp * .7; return mix(D, H_, smoothstep(.3, .7, f)); }
    float cr = 0.; for (int i = 0; i < 3; i++) { vec3 z = n * (2.2 + 1.9 * float(i)) + sd, c = floor(z); vec3 g = fract(z) - .5 - .28 * (vec3(h3(c), h3(c + 3.), h3(c + 7.)) - .5); float r = length(g); cr += smoothstep(.36, .30, r) * .22 - smoothstep(.40, .35, r) * smoothstep(.28, .34, r) * .35; } return mix(D, H_, clamp(f * 1.1 - cr, 0., 1.));
  }
  void main() {
    float d = length(p), aa = 1.3 / R; vec2 u = d > 0. ? p / d : vec2(0.); float in_ = smoothstep(1. + aa * .5, 1. - aa * .5, d);
    if (S.w > .5) {
      /* a star: grains that boil, a rim that darkens, and a glow that reaches far and fades to nothing at the edge of its square */
      vec3 n = vec3(p, sqrt(max(0., 1. - d * d))); float g = fbm(vec3(n.xy * 4.5, n.z * 4.5 + t * .05) + S.y * 9.), g2 = ridge(vec3(n.xy * 9., t * .09) + S.y * 5.), mu = n.z; vec3 c = mix(D, H_, smoothstep(.25, .8, g * .8 + .25 * g2)) * (.62 + .5 * sqrt(max(mu, 0.))); c += E * smoothstep(.58, .9, g2) * .35;
      float a = atan(p.y, p.x), ray = .72 + .55 * fbm(vec3(cos(a) * 2.6, sin(a) * 2.6, t * .03 + S.y)), far = max(0., d - 1.), fade = smoothstep(L.w, 1.3, d), halo = (.62 * exp(-far * 5.5) * ray + .22 * exp(-far * 1.5) + .10 / (1. + far * 9.)) * fade * L.z; o = vec4(mix(E * halo, c, in_), in_); return;
    }
    float k = clamp(L.z, 0., 1.), ca = 2. * k - 1., sa = sqrt(max(0., 1. - ca * ca)); vec3 n = vec3(p, sqrt(max(0., 1. - min(1., d * d)))), sun = vec3(L.xy * sa, ca); float mu = dot(n, sun), soft = max(.035, 1.6 / R), lit = k > .9995 ? 1. : k < .0005 ? 0. : smoothstep(-soft, soft, mu);
    float ct = cos(S.z), st = sin(S.z); vec3 m = vec3(n.x, n.y * .94 - n.z * .34, n.y * .34 + n.z * .94); m = vec3(m.x * ct + m.z * st, m.y, -m.x * st + m.z * ct); vec3 em, b = surf(m, em);
    float shade = .46 + .62 * pow(max(mu, 0.), .55), limb = .74 + .26 * n.z; vec3 day = b * shade * limb * 1.18, night = b * (.075 + .07 * n.z) + vec3(.014, .021, .040) * (.6 + .6 * n.z); float spec = (S.x > .5 && S.x < 1.5 || S.x > 8.5 && S.x < 10.5) ? pow(max(0., dot(reflect(-sun, n), vec3(0., 0., 1.))), 22.) * .35 : 0.;
    vec3 c = mix(night, day + spec, lit) + em * mix(1., .55, lit) * (.35 + .65 * n.z); float rim = pow(1. - n.z, 2.6); c += mix(vec3(.16, .22, .34), mix(H_, vec3(.7, .85, 1.), .55), lit) * rim * mix(.75, .55, lit);
    float ring = smoothstep(aa * 1.6, 0., abs(d - 1.)) * (1. - lit) * .55; c += vec3(.62, .72, .88) * ring;                                   /* the whole disc is always there to be seen: that is what it is worth */
    float side = dot(u, L.xy) * .5 + .5, air = exp(-max(0., d - 1.) * 9.) * smoothstep(L.w, 1.05, d) * step(1., d) * .34 * mix(.10, 1., k > .9995 ? 1. : smoothstep(.25, 1., side) * step(.0005, k)); vec3 ac = mix(H_, vec3(.65, .82, 1.), .5);
    o = vec4(mix(ac * air, c, in_), in_) * 1.;
  }`;
  const BV = `#version 300 es
  layout(location=0) in vec2 q; out vec2 p; void main() { p = q * .5 + .5; gl_Position = vec4(q, 0., 1.); }`;
  const SKY = `#version 300 es
  precision highp float; in vec2 p; out vec4 o; uniform vec2 res; uniform float sd; ${NOISE}
  void main() {
    vec2 x = p * res / 900.; vec3 q = vec3(x * 1.5, sd * 20.); float a = fbm(q), b = fbm(q * 1.7 + a * 1.6 + 5.), band = exp(-pow((p.y - .5 + (p.x - .5) * .34 + .13 * (a - .5)) * 2.5, 2.)); vec3 c = mix(vec3(.010, .016, .034), vec3(.020, .030, .062), p.y);
    c += vec3(.10, .13, .27) * band * pow(b, 2.1) * 1.35 + vec3(.24, .12, .20) * band * pow(max(0., a - .32), 2.) * 1.5 + vec3(.04, .12, .16) * pow(max(0., b - .42), 2.) * 2.2; c *= 1. - .45 * smoothstep(.52, .74, ridge(q * 1.5 + 9.)) * band;
    for (int i = 0; i < 3; i++) { float s = i == 0 ? 190. : i == 1 ? 104. : 47.; vec2 g = x * s, k = floor(g), f = fract(g) - .5; float h = h3(vec3(k, float(i) * 7. + sd * 9.)); if (h > (i == 2 ? .972 : .915 - band * .10)) { vec2 j = (vec2(h3(vec3(k, 3.)), h3(vec3(k, 8.))) - .5) * .6; float r = length(f - j), m = h3(vec3(k, 5.)); vec3 w = mix(vec3(1., .82, .66), vec3(.72, .84, 1.), h3(vec3(k, 6.))); c += w * (smoothstep(i == 2 ? .10 : .17, 0., r) + (i == 2 ? .12 * smoothstep(.34, 0., r) : 0.)) * pow(m, i == 2 ? 1.7 : 2.6) * (i == 2 ? 1.25 : .85); } }
    o = vec4(c, 1.);
  }`;
  const BF = `#version 300 es
  precision highp float; in vec2 p; out vec4 o; uniform sampler2D sky; uniform vec2 res; uniform vec4 cam, ring; uniform vec4 orb[8]; uniform vec4 col[8]; uniform int n;
  /* ring: radius round the sun, strength, centre · orb: centre, half-axes · col: colour and strength, a negative strength is dashed */
  void main() {
    vec2 x = vec2(p.x, 1. - p.y) * res, s = (p - .5) / 1.16 / cam.z + .5 + vec2(cam.x, -cam.y); vec3 c = texture(sky, s).rgb;
    for (int i = 0; i < 8; i++) { if (i >= n) break; vec2 d = x - orb[i].xy, a = orb[i].zw; float f = length(d / a), g = length(d / (a * a)) / max(f, 1e-4), e = abs(f - 1.) / max(g, 1e-6), w = smoothstep(1.15, .25, e), th = atan(d.y / a.y, d.x / a.x), st = abs(col[i].w); if (col[i].w < 0.) w *= step(.5, fract(th * 15.9155)); c += col[i].rgb * w * st * (.42 + .58 * smoothstep(-.6, .6, d.y / a.y)); c += col[i].rgb * st * .022 * exp(-e * .10); }
    if (ring.y > 0.) { float e = abs(length(x - ring.zw) - ring.x), th = atan(x.y - ring.w, x.x - ring.z); c += vec3(1., .80, .42) * (smoothstep(1.5, .4, e) * step(.36, fract(th * 9.5493)) * .95 + .10 * exp(-e * .2)) * ring.y; }
    o = vec4(c, 1.);
  }`;

  function stage(cv) {
    const gl = cv.getContext('webgl2', { antialias: false, alpha: false, powerPreference: 'high-performance' }); if (!gl) return null;
    const make = (v, f) => { const P = gl.createProgram(); for (const [t, s] of [[gl.VERTEX_SHADER, v], [gl.FRAGMENT_SHADER, f]]) { const x = gl.createShader(t); gl.shaderSource(x, s); gl.compileShader(x); gl.attachShader(P, x); P['s' + t] = x; } gl.linkProgram(P); if (!gl.getProgramParameter(P, gl.LINK_STATUS)) throw new Error('sun shader: ' + [gl.VERTEX_SHADER, gl.FRAGMENT_SHADER].map((t) => gl.getShaderInfoLog(P['s' + t])).join(' ') + gl.getProgramInfoLog(P)); return P; };
    const ball = make(VS, FS), back = make(BV, BF), sky = make(BV, SKY), U = (P, n) => gl.getUniformLocation(P, n), quad = gl.createBuffer(); gl.bindBuffer(gl.ARRAY_BUFFER, quad); gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), gl.STATIC_DRAW);
    const va = gl.createVertexArray(), inst = gl.createBuffer(), N = 21, MAX = 40, buf = new Float32Array(N * MAX); gl.bindVertexArray(va); gl.bindBuffer(gl.ARRAY_BUFFER, quad); gl.enableVertexAttribArray(0); gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0); gl.bindBuffer(gl.ARRAY_BUFFER, inst); gl.bufferData(gl.ARRAY_BUFFER, buf.byteLength, gl.DYNAMIC_DRAW); let off = 0; for (const [i, n] of [[1, 4], [2, 4], [3, 4], [4, 3], [5, 3], [6, 3]]) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, n, gl.FLOAT, false, N * 4, off); gl.vertexAttribDivisor(i, 1); off += n * 4; }
    const vb = gl.createVertexArray(); gl.bindVertexArray(vb); gl.bindBuffer(gl.ARRAY_BUFFER, quad); gl.enableVertexAttribArray(0); gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
    const tex = gl.createTexture(), fb = gl.createFramebuffer(); let W = 1, H = 1, D = 1, seed = .37; const K = { gl, lost: false };
    cv.addEventListener('webglcontextlost', (e) => { e.preventDefault(); K.lost = true; });
    /* the sky is painted once for each size, a little larger than the window so that it can drift */
    K.size = (w, h, dpr) => { W = w; H = h; D = dpr; cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr); const tw = Math.min(2600, Math.round(cv.width * 1.16)), th = Math.min(1800, Math.round(cv.height * 1.16)); gl.bindTexture(gl.TEXTURE_2D, tex); gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, tw, th, 0, gl.RGBA, gl.UNSIGNED_BYTE, null); for (const [a, b] of [[gl.TEXTURE_MIN_FILTER, gl.LINEAR], [gl.TEXTURE_MAG_FILTER, gl.LINEAR], [gl.TEXTURE_WRAP_S, gl.MIRRORED_REPEAT], [gl.TEXTURE_WRAP_T, gl.MIRRORED_REPEAT]]) gl.texParameteri(gl.TEXTURE_2D, a, b); gl.bindFramebuffer(gl.FRAMEBUFFER, fb); gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, tex, 0); gl.viewport(0, 0, tw, th); gl.disable(gl.BLEND); gl.useProgram(sky); gl.uniform2f(U(sky, 'res'), w * 1.16, h * 1.16); gl.uniform1f(U(sky, 'sd'), seed); gl.bindVertexArray(vb); gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4); gl.bindFramebuffer(gl.FRAMEBUFFER, null); };
    K.seed = (s) => { seed = s; };
    /* state: { t, bodies: [{ x, y, r, lit, kind, seed, dim, star }], sun: { x, y }, ring, orbits: [{ x, y, a, b, dash, on }], drift: [x, y], zoom } — everything in css pixels */
    K.draw = (S) => {
      if (K.lost) return; gl.viewport(0, 0, cv.width, cv.height); gl.disable(gl.BLEND); gl.useProgram(back); gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, tex); gl.uniform1i(U(back, 'sky'), 0); gl.uniform2f(U(back, 'res'), W, H); gl.uniform4f(U(back, 'cam'), S.drift[0], S.drift[1], 1 + .05 * (S.zoom - 1), 0); const O = S.orbits.slice(0, 8), a = new Float32Array(32), c = new Float32Array(32); O.forEach((o, i) => { a.set([o.x, o.y, o.a, o.b], i * 4); c.set([.42, .55, .80, (o.dash ? -1 : 1) * o.on], i * 4); }); gl.uniform4fv(U(back, 'orb'), a); gl.uniform4fv(U(back, 'col'), c); gl.uniform1i(U(back, 'n'), O.length); gl.uniform4f(U(back, 'ring'), S.ring ? S.ring.r : 0, S.ring ? S.ring.on : 0, S.sun.x, S.sun.y); gl.bindVertexArray(vb); gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
      const B = S.bodies.filter((b) => b.r > .4 && (b.dim == null || b.dim > .01)).sort((p, q) => (p.star ? p.y - .1 : p.y) - (q.star ? q.y - .1 : q.y)).slice(0, MAX); B.forEach((b, i) => { const k = KIND[b.kind] || KIND.rock, d = Math.hypot(S.sun.x - b.x, S.sun.y - b.y) || 1, C = b.star === 1 ? ['#ff9a2e', '#fff3c8', '#ffb347'] : b.star === 2 ? ['#7c1409', '#ff6a3a', '#ff3b1f'] : k.slice(1), ext = b.star ? (b.star === 1 ? 3.6 : 3.0) : 1.55, q = i * N; buf.set([b.x, b.y, b.r, ext], q); buf.set([(S.sun.x - b.x) / d, (S.sun.y - b.y) / d, b.star ? b.glow == null ? 1 : b.glow : b.lit, ext], q + 4); buf.set([b.star ? 0 : k[0], b.seed, b.star ? 0 : S.t * TAU / (70 + 60 * b.seed) + b.seed * 6, b.star || 0], q + 8); const m = b.dim == null ? 1 : b.dim; C.forEach((h, j) => { const v = rgb(h); buf.set(v.map((x) => x * m), q + 12 + j * 3); }); });
      gl.enable(gl.BLEND); gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA); gl.useProgram(ball); gl.uniform2f(U(ball, 'res'), W, H); gl.uniform1f(U(ball, 't'), S.t); gl.bindVertexArray(va); gl.bindBuffer(gl.ARRAY_BUFFER, inst); gl.bufferSubData(gl.ARRAY_BUFFER, 0, buf); gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, B.length);
    };
    K.sync = () => { const x = new Uint8Array(4); gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, x); return x; }; return K;
  }

  /* ── the same on a plain canvas: for the gallery, and for machines without a graphics card ── */
  function flat(cv) {
    const g = cv.getContext('2d'); let W = 1, H = 1, D = 1, seed = .37, back = null; const K = { flat: true, lost: false }, rnd = (a) => { const s = Math.sin(a * 127.1 + seed * 311.7) * 43758.5453; return s - Math.floor(s); };
    const css = (h, k = 1, a = 1) => { const c = rgb(h); return `rgba(${c.map((x) => Math.round(clamp(x * k, 0, 1) * 255)).join(',')},${a})`; };
    K.size = (w, h, dpr) => { W = w; H = h; D = dpr; cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr); back = document.createElement('canvas'); back.width = cv.width; back.height = cv.height; const b = back.getContext('2d'); b.scale(D, D); const a = b.createLinearGradient(0, 0, 0, H); a.addColorStop(0, '#050a16'); a.addColorStop(1, '#03060d'); b.fillStyle = a; b.fillRect(0, 0, W, H); for (let i = 0; i < 9; i++) { const x = W * i / 8, y = H * (.78 - .07 * i + .16 * (rnd(i + 2) - .5)), r = Math.max(W, H) * (.16 + .14 * rnd(i + 9)), q = b.createRadialGradient(x, y, 0, x, y, r); q.addColorStop(0, i % 3 === 1 ? 'rgba(92,52,92,.13)' : 'rgba(48,66,140,.17)'); q.addColorStop(1, 'rgba(20,30,60,0)'); b.fillStyle = q; b.fillRect(0, 0, W, H); } const n = Math.round(W * H / 620); for (let i = 0; i < n; i++) { const m = Math.pow(rnd(i + 31), 4), x = rnd(i + 51) * W, y = rnd(i + 77) * H; b.fillStyle = `rgba(${rnd(i) > .5 ? '205,222,255' : '255,232,208'},${(.18 + .75 * m).toFixed(2)})`; b.beginPath(); b.arc(x, y, .35 + .95 * m, 0, TAU); b.fill(); } };
    K.seed = (s) => { seed = s; }; K.sync = () => g.getImageData(0, 0, 1, 1);
    /* the lit part of a disc: a half disc toward the sun and a half ellipse. Its area is exactly the lit fraction */
    const phase = (r, k) => { g.beginPath(); g.arc(0, 0, r, -Math.PI / 2, Math.PI / 2); const q = (1 - 2 * k) * r; g.ellipse(0, 0, Math.abs(q), r, 0, Math.PI / 2, -Math.PI / 2, q > 0); g.closePath(); };
    function planet(b, S) {
      const k = KIND[b.kind] || KIND.rock, [no, d, l, e] = k, r = b.r, m = b.dim == null ? 1 : b.dim; g.save(); g.globalAlpha = m; g.translate(b.x, b.y); const th = Math.atan2(S.sun.y - b.y, S.sun.x - b.x);
      if (r > 3 && b.lit > .02) { const a = g.createRadialGradient(0, 0, r * .96, 0, 0, r * 1.28); a.addColorStop(0, css(l, 1, .26 * Math.min(1, b.lit + .2))); a.addColorStop(1, css(l, 1, 0)); g.fillStyle = a; g.beginPath(); g.arc(0, 0, r * 1.28, 0, TAU); g.fill(); }
      const skin = (lit) => { const a = g.createRadialGradient(0, 0, 0, 0, 0, r); a.addColorStop(0, css(l, lit ? .98 : .10)); a.addColorStop(.72, css(l, lit ? .72 : .07)); a.addColorStop(1, css(d, lit ? .95 : .12)); g.fillStyle = a; g.fillRect(-r, -r, 2 * r, 2 * r); if (r < 5) return; g.globalAlpha = m * (lit ? .55 : .10); const n = clamp(Math.round(r / 4.5), 3, 15);
        if ([3, 4, 5, 9, 10, 11, 12, 13].includes(no)) for (let i = 0; i < n; i++) { const y = -r + 2 * r * (i + .5) / n + (rnd(i + b.seed * 90) - .5) * r / n, h = r / n * (.5 + rnd(i + 7 + b.seed * 50)); g.fillStyle = i % 2 ? css(d) : css(l, 1.15); g.beginPath(); g.ellipse(0, y, Math.sqrt(Math.max(0, r * r - y * y)) * 1.02, Math.max(.5, h * .6), 0, 0, TAU); g.fill(); }
        else for (let i = 0; i < n * 3; i++) { const a_ = rnd(i * 3.1 + b.seed * 70) * TAU, q = Math.sqrt(rnd(i * 5.7 + b.seed * 30)) * r * .95, s = r * (.06 + .17 * rnd(i * 1.9 + 4)) * (1 - .55 * q / r); g.fillStyle = no === 1 ? i % 2 ? 'rgba(240,248,255,.8)' : css(d) : i % 2 ? css(d) : css(l, 1.2); g.beginPath(); g.ellipse(Math.cos(a_) * q, Math.sin(a_) * q, s * (no === 1 ? 2 : 1.1), s * .62, no === 1 ? .2 : a_, 0, TAU); g.fill(); } g.globalAlpha = m; };
      g.save(); g.beginPath(); g.arc(0, 0, r, 0, TAU); g.clip(); skin(false); if ([0, 2, 6, 14].includes(no) && r > 5) for (let i = 0; i < clamp(r * 1.4, 8, 90); i++) { const a_ = rnd(i * 2.3 + b.seed * 11) * TAU, q = Math.sqrt(rnd(i * 4.9 + b.seed * 17)) * r * .94; g.fillStyle = css(e, 1, .30 + .5 * rnd(i)); g.beginPath(); g.arc(Math.cos(a_) * q, Math.sin(a_) * q, clamp(r * .016, .5, 1.3), 0, TAU); g.fill(); }
      if (b.lit > .004) { g.save(); g.rotate(th); if (b.lit < .9995) { phase(r, b.lit); g.clip(); } g.rotate(-th); skin(true); g.restore(); } g.restore();
      if (b.lit < .9995) { g.strokeStyle = 'rgba(160,182,220,.5)'; g.lineWidth = Math.min(1, r / 6); g.beginPath(); g.arc(0, 0, r, 0, TAU); g.stroke(); } g.restore();
    }
    const star = (b) => { const two = b.star === 2, c = two ? ['#ff9a6a', '#e0431f', '#8c1a0c', '255,70,36'] : ['#fffbe8', '#ffd476', '#ff9d2c', '255,186,84']; const gl = b.glow == null ? 1 : b.glow, a = g.createRadialGradient(b.x, b.y, b.r * .9, b.x, b.y, b.r * 3.1); a.addColorStop(0, `rgba(${c[3]},${.5 * gl})`); a.addColorStop(.25, `rgba(${c[3]},${.17 * gl})`); a.addColorStop(1, `rgba(${c[3]},0)`); g.fillStyle = a; g.beginPath(); g.arc(b.x, b.y, b.r * 3.1, 0, TAU); g.fill(); const s = g.createRadialGradient(b.x, b.y, 0, b.x, b.y, b.r); s.addColorStop(0, c[0]); s.addColorStop(.62, c[1]); s.addColorStop(1, c[2]); g.fillStyle = s; g.beginPath(); g.arc(b.x, b.y, b.r, 0, TAU); g.fill(); };
    K.draw = (S) => {
      if (!back) return; g.setTransform(1, 0, 0, 1, 0, 0); g.drawImage(back, 0, 0); g.setTransform(D, 0, 0, D, 0, 0); for (const o of S.orbits) { g.strokeStyle = `rgba(112,142,200,${clamp(o.on, 0, 1) * .9})`; g.lineWidth = 1; g.setLineDash(o.dash ? [5, 5] : []); g.beginPath(); g.ellipse(o.x, o.y, o.a, o.b, 0, 0, TAU); g.stroke(); } g.setLineDash([]);
      for (const b of S.bodies.filter((b) => b.r > .4 && (b.dim == null || b.dim > .01)).sort((p, q) => p.y - q.y)) b.star ? star(b) : planet(b, S); if (S.ring && S.ring.on > 0) { g.strokeStyle = `rgba(255,206,112,${S.ring.on})`; g.lineWidth = 1.5; g.setLineDash([6, 4]); g.beginPath(); g.arc(S.sun.x, S.sun.y, S.ring.r, 0, TAU); g.stroke(); g.setLineDash([]); }
    }; return K;
  }
  window.SunGL = { KIND, orbit, place, system, years, halves, fits, stage, flat, seedOf };
})();
