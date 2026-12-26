/* Tella · genseren (genser.js)
 * The sweater on the needles, drawn from the engine's own round plan: one drawn stitch per real stitch, in the
 * design's colours, band and name included. What the knitter has done is in full colour, the rest is a pale ghost
 * of the finished sweater, and the round on the needles is marked. Plus the milestones on the way (merker) and the
 * knitting stats (today, days in a row, pace, time left). window.TellaGenser; needs Tella (tella.js) and TellaMotor.
 *
 * The picture is the front of a top-down raglan laid flat. The neck band and the yoke widen round by round (a yoke
 * round shows the front and half of each sleeve), the body hangs from the division, and each sleeve hangs from the
 * yoke's outer corner, turned 10° out. Units are stitch widths and a round is st/rd of a stitch tall, so the
 * proportions follow the knitter's gauge. The wearer's left sleeve (ermeV) is on the viewer's right.
 * A hat (pattern.kind 'lue') is drawn from the brim up: each round half its stitches wide, the crown narrowing to the
 * gathered top, and the pompom on top once it is made. Mittens (kind 'votter') are seen as two hands held up with their
 * backs to you, so the band and the name read right: the right mitten on the left with its thumb out to the left, the
 * left mitten on the right. Each grows from its cuff, and the thumbs come last.
 */
(function () {
'use strict';
const T = window.Tella, M = window.TellaMotor;
const THETA = 10 * Math.PI / 180;
// Yarn colours for a sweater without colourwork; the knitter picks one in the log.
const PLAIN = [['naturhvit', '#ebe1ce'], ['lys grå', '#b9b5ad'], ['koks', '#4b4a4f'], ['marineblå', '#24344f'],
  ['rød', '#b3302b'], ['flaskegrønn', '#2f5d4a'], ['sennep', '#c9962b'], ['lyng', '#7d4c7b']];

const reduced = () => window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
const knits = t => t.kind === 'round' || t.kind === 'row';
// Stitches worked in a task: every round and row, and the cast-on.
const worked = t => knits(t) || t.title === 'Legg opp' ? (t.sts || 0) : 0;

// ─── geometry ────────────────────────────────────────────────────────────────────────────────────────

function toG(fr, x, y) {
  const c = Math.cos(fr.a), s = Math.sin(fr.a);
  return [fr.x + x * c - y * s, fr.y + x * s + y * c];
}

/* The garment as rows of stitches in frames, plus where each task of the plan sits. */
function model(pattern, plan, opts) {
  return pattern.kind === 'lue' ? hatModel(pattern, plan, opts) : pattern.kind === 'votter' ? mittenModel(pattern, plan, opts) : pattern.kind === 'sokker' ? sockModel(pattern, plan, opts) : sweaterModel(pattern, plan, opts);
}
function colorsOf(pattern, o) {
  const cw = pattern.colorwork, main = cw ? cw.palette[cw.main].hex : (o.color || PLAIN[0][1]);
  const colors = { '.': main };
  if (cw) Object.keys(cw.palette).forEach(key => { if (key !== cw.main) colors[key] = cw.palette[key].hex; });
  return { main, colors };
}
function bounds(rows, frames, rho) {
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  const take = (gx, gy) => { if (gx < minX) minX = gx; if (gx > maxX) maxX = gx; if (gy < minY) minY = gy; if (gy > maxY) maxY = gy; };
  rows.forEach(r => {
    if (r.circle) { const c = r.circle; take(c.cx - c.r, c.cy - c.r); take(c.cx + c.r, c.cy + c.r); return; }
    [[r.x0, r.y], [r.x0 + r.w, r.y], [r.x0, r.y + rho], [r.x0 + r.w, r.y + rho]].forEach(([x, y]) => { const [gx, gy] = toG(frames[r.fr], x, y); take(gx, gy); });
  });
  return { minX, minY, maxX, maxY };
}

function hatModel(pattern, plan, opts) {
  const o = opts || {}, k = pattern.counts, sp = pattern.spec, cw = pattern.colorwork;
  const rho = sp.st / sp.rd, { main, colors } = colorsOf(pattern, o);
  const front = cw ? M.frontPreview(pattern, { sewn: true }) : null;
  const frames = { body: { x: 0, y: 0, a: 0 } };
  const rows = [], marks = new Array(plan.length);
  let count = 0, last = -1;
  plan.forEach((t, i) => {
    if (t.kind === 'round') {
      const w = t.sts / 2, y = -(count + 1) * rho;                 // upwards from the cast-on edge
      rows.push({ i, fr: 'body', x0: -w / 2, y, w, rib: t.title === 'Vrangbord', chars: t.cw && front ? front[t.cw.d] : null, rag: null });
      marks[i] = { type: 'row', fr: 'body', x0: -w / 2, y, w, h: rho };
      last = rows.length - 1; count++;
    } else if (t.title === 'Legg opp') marks[i] = { type: 'edge', fr: 'body', x0: -k.N / 4, y: 0, w: k.N / 2 };
    else if (t.off && last >= 0) marks[i] = { type: 'edge', fr: 'body', x0: rows[last].x0, y: rows[last].y, w: rows[last].w };
    else if (t.title === 'Mål arbeidet' && last >= 0) marks[i] = { type: 'row', fr: 'body', x0: rows[last].x0, y: rows[last].y, w: rows[last].w, h: rho, measure: true };
    else marks[i] = { type: 'all' };
  });
  const pi = plan.findIndex(t => t.title === 'Dusken');
  if (pi >= 0) {                                                    // the pompom sits on the gathered top
    const r = pattern.finished.pompom / 2 * sp.st / 10, top = rows[last].y;
    const circle = { cx: 0, cy: top - r * 0.8, r };
    rows.push({ i: pi, fr: 'body', circle, x0: -r, y: circle.cy - r, w: 2 * r, chars: null });
    marks[pi] = { type: 'circle', fr: 'body', x0: -r, y: circle.cy - r, w: 2 * r, h: 2 * r };
  }
  return { rows, marks, frames, rho, R: pattern.order.R || 4, colors, main, plain: !cw, bbox: bounds(rows, frames, rho),
    key: ['lue', plan.length, rows.length, main, JSON.stringify(colors), k.N, sp.st, sp.rd].join('|') };
}

function mittenModel(pattern, plan, opts) {
  const o = opts || {}, k = pattern.counts, sp = pattern.spec, cw = pattern.colorwork;
  const rho = sp.st / sp.rd, { main, colors } = colorsOf(pattern, o);
  const front = cw ? M.frontPreview(pattern, { sewn: true }) : null;
  const w = k.n / 2, gap = Math.max(4, w * 0.18), cx = w / 2 + gap / 2;
  const base = -(k.cuffRows + k.thumbRow + 0.5) * rho, tilt = 30 * Math.PI / 180, inset = (k.thumbSts / 2) * 0.35;
  const frames = {
    H: { x: -cx, y: 0, a: 0 }, V: { x: cx, y: 0, a: 0 },
    TH: { x: -cx - w / 2 + inset, y: base, a: -tilt }, TV: { x: cx + w / 2 - inset, y: base, a: tilt },     // thumbs point outwards
  };
  const FR = { vottH: 'H', vottV: 'V', tommelH: 'TH', tommelV: 'TV' };
  const rows = [], marks = new Array(plan.length), count = { H: 0, V: 0, TH: 0, TV: 0 }, last = { H: -1, V: -1, TH: -1, TV: -1 };
  plan.forEach((t, i) => {
    const fr = FR[t.piece];
    if (!fr) { marks[i] = { type: 'all' }; return; }
    if (t.kind === 'round') {
      const wd = t.sts / 2, y = -(count[fr] + 1) * rho;
      rows.push({ i, fr, x0: -wd / 2, y, w: wd, rib: t.title === 'Vrangbord', chars: t.cw && front ? front[t.cw.d] : null, rag: null });
      marks[i] = { type: 'row', fr, x0: -wd / 2, y, w: wd, h: rho };
      last[fr] = rows.length - 1; count[fr]++;
    } else if (t.title === 'Legg opp') marks[i] = { type: 'edge', fr, x0: -t.sts / 4, y: 0, w: t.sts / 2 };
    else if (t.title === 'Tommelen på pinnene') marks[i] = { type: 'edge', fr, x0: -t.sts / 4, y: 0, w: t.sts / 2 };
    else if (t.off && last[fr] >= 0) marks[i] = { type: 'edge', fr, x0: rows[last[fr]].x0, y: rows[last[fr]].y, w: rows[last[fr]].w };
    else marks[i] = { type: 'all' };
  });
  return { rows, marks, frames, order: ['TH', 'TV', 'H', 'V'], rho, R: pattern.order.R || 4, colors, main, plain: !cw, bbox: bounds(rows, frames, rho),
    key: ['votter', plan.length, rows.length, main, JSON.stringify(colors), k.n, sp.st, sp.rd].join('|') };
}

// Socks (kind 'sokker') seen from the side, the pair next to each other: each leg grows down from the cuff, the heel
// flap and the heel turn continue it, and the foot grows out to the right from the heel to the toe.
function sockModel(pattern, plan, opts) {
  const o = opts || {}, k = pattern.counts, sp = pattern.spec, cw = pattern.colorwork;
  const rho = sp.st / sp.rd, { main, colors } = colorsOf(pattern, o);
  const front = cw ? M.frontPreview(pattern, { sewn: true }) : null;
  const w = k.n / 2, legLen = (k.legRows + k.flapRows + k.turnRows) * rho, footLen = (k.footRows + k.toeRows) * rho;
  const gap = Math.max(6, w * 0.4), D = w + footLen + gap;
  const frames = {
    L1: { x: 0, y: 0, a: Math.PI }, L2: { x: D, y: 0, a: Math.PI },                       // legs grow downwards
    F1: { x: -w / 2, y: legLen - w / 2, a: Math.PI / 2 }, F2: { x: D - w / 2, y: legLen - w / 2, a: Math.PI / 2 },   // feet grow to the right
  };
  const rows = [], marks = new Array(plan.length), count = { L1: 0, L2: 0, F1: 0, F2: 0 }, last = { L1: -1, L2: -1, F1: -1, F2: -1 };
  plan.forEach((t, i) => {
    const side = t.piece === 'sokk1' ? '1' : t.piece === 'sokk2' ? '2' : null;
    if (!side) { marks[i] = { type: 'all' }; return; }
    const fr = (t.phase === 'fot' || t.phase === 'taa' ? 'F' : 'L') + side;
    if (t.kind === 'round' || t.kind === 'row') {
      const wd = Math.max(2, (t.kind === 'row' ? t.sts : t.sts / 2)), y = -(count[fr] + 1) * rho;
      const ww = t.kind === 'row' ? Math.min(w, wd / 2) : Math.min(w * 1.4, wd);
      rows.push({ i, fr, x0: -ww / 2, y, w: ww, rib: t.title === 'Vrangbord', chars: t.cw && front ? front[t.cw.d] : null, rag: null });
      marks[i] = { type: 'row', fr, x0: -ww / 2, y, w: ww, h: rho };
      last[fr] = rows.length - 1; count[fr]++;
    } else if (t.title === 'Legg opp') marks[i] = { type: 'edge', fr, x0: -w / 2, y: 0, w };
    else if (t.title === 'Kilemaskene') marks[i] = { type: 'edge', fr, x0: -w / 2, y: 0, w };
    else if (t.off && last[fr] >= 0) marks[i] = { type: 'edge', fr, x0: rows[last[fr]].x0, y: rows[last[fr]].y, w: rows[last[fr]].w };
    else marks[i] = { type: 'all' };
  });
  return { rows, marks, frames, order: ['L1', 'F1', 'L2', 'F2'], rho, R: pattern.order.R || 4, colors, main, plain: !cw, bbox: bounds(rows, frames, rho),
    key: ['sokker', plan.length, rows.length, main, JSON.stringify(colors), k.n, sp.st, sp.rd].join('|') };
}

function sweaterModel(pattern, plan, opts) {
  const o = opts || {};
  const k = pattern.counts, sp = pattern.spec, cw = pattern.colorwork;
  const rho = sp.st / sp.rd, { main, colors } = colorsOf(pattern, o);
  const front = cw ? M.frontPreview(pattern, { sewn: true }) : null;
  const R = pattern.order.R || 4, Sl = k.Sl;
  const yDiv = (k.neckRows + k.Ry) * rho, half = (k.Fy + k.Sy) / 2;
  const frames = { body: { x: 0, y: 0, a: 0 }, V: { x: half, y: yDiv, a: -THETA }, H: { x: -half, y: yDiv, a: THETA } };
  const rows = [], marks = new Array(plan.length), count = { body: 0, V: 0, H: 0 }, last = { body: -1, V: -1, H: -1 };
  const sleeveChars = r => { const row = cw.sleeve.rows[r], q = Sl / 4; return row.slice(q, q + Sl / 2).split('').reverse().join(''); };
  let f = k.f0;
  plan.forEach((t, i) => {
    const fr = t.piece === 'ermeV' ? 'V' : t.piece === 'ermeH' ? 'H' : 'body';
    const y = count[fr] * rho;
    if (t.kind === 'round') {
      let w, x0, chars = null, rag = null;
      if (fr === 'body') {
        w = t.phase === 'bol' ? k.B / 2 : t.sts / 2;
        x0 = -w / 2;
        if (t.cw && t.cw.where === 'body' && front) chars = front[t.cw.d != null ? t.cw.d : t.cw.r];
        if (t.phase === 'baerestykke') { if (/^Økeomgang [AB]/.test(t.title)) f += 2; rag = f / 2; }
      } else {
        w = t.sts / 2;
        x0 = (fr === 'V' ? -Sl / 4 : Sl / 4) - w / 2;
        if (t.cw && t.cw.where === 'sleeve' && cw && cw.sleeve) chars = sleeveChars(t.cw.r);
      }
      rows.push({ i, fr, x0, y, w, rib: t.title === 'Vrangbord', chars, rag });
      last[fr] = rows.length - 1;
      marks[i] = { type: 'row', fr, x0, y, w, h: rho };
      count[fr]++;
    } else if (t.kind === 'row') marks[i] = { type: 'back', fr: 'body', x0: -k.N / 4, y: k.neckRows * rho, w: k.N / 2, h: 2 * rho };
    else if (t.title === 'Legg opp') marks[i] = { type: 'edge', fr: 'body', x0: -k.N / 4, y: 0, w: k.N / 2 };
    else if (t.title === 'Del til bol og ermer') marks[i] = { type: 'edge', fr: 'body', x0: -half, y: yDiv, w: 2 * half };
    else if (t.title === 'Ermet på pinnene') marks[i] = { type: 'edge', fr, x0: (fr === 'V' ? -Sl / 2 : 0), y: 0, w: Sl / 2 };
    else if (t.off && last[fr] >= 0) marks[i] = { type: 'edge', fr, x0: rows[last[fr]].x0, y, w: rows[last[fr]].w };
    else if (t.title === 'Mål arbeidet' && last[fr] >= 0) { const r = rows[last[fr]]; marks[i] = { type: 'row', fr, x0: r.x0, y: r.y, w: r.w, h: rho, measure: true }; }
    else marks[i] = { type: 'all' };
  });
  return { rows, marks, frames, rho, R, colors, main, plain: !cw, bbox: bounds(rows, frames, rho),
    key: [plan.length, rows.length, main, JSON.stringify(colors), k.B, k.Sl, sp.st, sp.rd].join('|') };
}

// ─── drawing ─────────────────────────────────────────────────────────────────────────────────────────

function offscreen(w, h) { const c = document.createElement('canvas'); c.width = Math.max(1, w); c.height = Math.max(1, h); return c; }

// One stitch in device pixels: a knit V (two leaning legs) or a purl bump, on the darker valley between stitches.
function sprite(hex, sw, sh, purl) {
  const W = Math.ceil(sw) + 1, H = Math.ceil(sh) + 1, c = offscreen(W, H), g = c.getContext('2d');
  g.fillStyle = T.shade(hex, -0.42); g.fillRect(0, 0, W, H);
  if (purl) {
    g.fillStyle = T.shade(hex, -0.1);
    g.beginPath(); g.ellipse(sw / 2, sh / 2, sw * 0.5, sh * 0.32, 0, 0, 2 * Math.PI); g.fill();
    return c;
  }
  const leg = (cx, rot) => {
    g.save(); g.translate(cx, sh / 2); g.rotate(rot);
    g.beginPath(); g.ellipse(0, 0, sw * 0.26, sh * 0.64, 0, 0, 2 * Math.PI);
    g.fillStyle = hex; g.fill();
    if (sw >= 4) { g.lineWidth = Math.max(0.6, sw * 0.06); g.strokeStyle = T.shade(hex, -0.28); g.stroke(); }
    g.restore();
  };
  leg(sw * 0.3, -0.42); leg(sw * 0.7, 0.42);
  return c;
}

/* Paint the whole sweater once, in full colour (and its silhouette), at a size. Composing a state is then cheap. */
function paint(mdl, L) {
  const W = Math.round(L.cssW * L.dpr), H = Math.round(L.cssH * L.dpr), kd = L.scale * L.dpr;
  const full = offscreen(W, H), sil = offscreen(W, H), fg = full.getContext('2d'), sg = sil.getContext('2d');
  const sw = kd, sh = kd * mdl.rho, fine = sw >= 2.6;
  const cache = {};
  const spr = (hex, purl) => cache[hex + purl] || (cache[hex + purl] = sprite(hex, sw, sh, purl));
  const purlAt = (r, j) => r.rib && (mdl.R === 4 ? j % 4 >= 2 : j % 2 === 1);
  (mdl.order || ['V', 'H', 'body']).filter(name => mdl.frames[name]).forEach(name => {   // behind first: sleeves under the body, thumbs under the hands
    const fr = mdl.frames[name], c = Math.cos(fr.a), s = Math.sin(fr.a);
    const ox = L.ox * L.dpr + fr.x * kd, oy = L.oy * L.dpr + fr.y * kd;
    const set = g => g.setTransform(kd * c, kd * s, -kd * s, kd * c, ox, oy);
    set(fg); set(sg);
    sg.fillStyle = '#000';
    mdl.rows.forEach(r => {
      if (r.fr !== name) return;
      if (r.circle) { pompom(fg, sg, r.circle, mdl.main); return; }
      sg.fillRect(r.x0 - 0.15, r.y - 0.1, r.w + 0.3, mdl.rho + 0.2);
      for (let j = 0; j < r.w; j++) {
        const hex = mdl.colors[r.chars ? r.chars[j] : '.'] || mdl.main;
        if (fine) fg.drawImage(spr(hex, purlAt(r, j)), 0, 0, sw, sh, r.x0 + j, r.y, 1.06, mdl.rho * 1.06);
        else { fg.fillStyle = purlAt(r, j) ? T.shade(hex, -0.18) : hex; fg.fillRect(r.x0 + j, r.y, 1.04, mdl.rho * 1.04); }
      }
      if (r.rag != null) {                            // the raglan lines, where the increases are
        fg.fillStyle = 'rgba(0,0,0,.16)';
        fg.fillRect(-r.rag - 0.5, r.y, 1, mdl.rho); fg.fillRect(r.rag - 0.5, r.y, 1, mdl.rho);
      }
    });
    if (!fine) {                                      // small: a faint line between rounds instead of the V's
      fg.fillStyle = 'rgba(0,0,0,.07)';
      mdl.rows.forEach(r => { if (r.fr === name) fg.fillRect(r.x0, r.y + mdl.rho * 0.86, r.w, mdl.rho * 0.14); });
    }
  });
  return { full, sil };
}

// A pompom: a few hundred short strands from the middle, darker underneath, drawn the same way every time.
function pompom(fg, sg, c, hex) {
  let seed = 7;
  const rnd = () => { seed = (seed * 16807) % 2147483647; return seed / 2147483647; };
  fg.lineCap = 'round';
  for (let j = 0; j < 420; j++) {
    const a = rnd() * 2 * Math.PI, len = c.r * (0.55 + 0.45 * Math.sqrt(rnd()));
    fg.strokeStyle = T.shade(hex, Math.sin(a) > 0.3 ? -0.25 * rnd() - 0.08 : 0.16 * rnd() - 0.04);
    fg.lineWidth = Math.max(0.18, c.r * 0.07);
    fg.beginPath(); fg.moveTo(c.cx + Math.cos(a) * len * 0.15, c.cy + Math.sin(a) * len * 0.15); fg.lineTo(c.cx + Math.cos(a) * len, c.cy + Math.sin(a) * len); fg.stroke();
  }
  sg.beginPath(); sg.arc(c.cx, c.cy, c.r, 0, 2 * Math.PI); sg.fill();
}

function layoutFor(mdl, cssW, maxH, pad) {
  const b = mdl.bbox, bw = b.maxX - b.minX, bh = b.maxY - b.minY;
  const scale = Math.max(0.2, Math.min((cssW - 2 * pad) / bw, (maxH - 2 * pad) / bh));
  const cssH = Math.ceil(bh * scale + 2 * pad);
  return { cssW, cssH, scale, dpr: Math.min(2, window.devicePixelRatio || 1),
    ox: (cssW - bw * scale) / 2 - b.minX * scale, oy: pad - b.minY * scale };
}

function quad(mdl, L, fr, x0, y, w, h, grow) {
  const g = grow || 0, pts = [[x0, y - g], [x0 + w, y - g], [x0 + w, y + h + g], [x0, y + h + g]];
  return pts.map(([x, yy]) => { const [gx, gy] = toG(mdl.frames[fr], x, yy); return [(L.ox + gx * L.scale) * L.dpr, (L.oy + gy * L.scale) * L.dpr]; });
}
function addQuad(path, q) { path.moveTo(q[0][0], q[0][1]); for (let j = 1; j < 4; j++) path.lineTo(q[j][0], q[j][1]); path.closePath(); }
function addShape(path, mdl, L, r) {
  if (!r.circle) return addQuad(path, quad(mdl, L, r.fr, r.x0, r.y, r.w, mdl.rho, 0.04));
  const [gx, gy] = toG(mdl.frames[r.fr], r.circle.cx, r.circle.cy), X = (L.ox + gx * L.scale) * L.dpr, Y = (L.oy + gy * L.scale) * L.dpr, R = r.circle.r * L.scale * L.dpr;
  path.moveTo(X + R, Y); path.arc(X, Y, R, 0, 2 * Math.PI); path.closePath();
}

// Compose a state: the ghost (silhouette and the finished design, faint), what is knitted, the round on the needles.
function compose(g, mdl, L, layers, pos, partial) {
  const dark = T.isDark();
  g.setTransform(1, 0, 0, 1, 0, 0);
  g.clearRect(0, 0, g.canvas.width, g.canvas.height);
  g.globalAlpha = dark ? 0.12 : 0.05; g.drawImage(layers.tint, 0, 0);
  g.globalAlpha = dark ? 0.24 : 0.17; g.drawImage(layers.full, 0, 0);
  g.globalAlpha = 1;
  const done = new Path2D();
  let any = false;
  mdl.rows.forEach(r => { if (r.i < pos) { addShape(done, mdl, L, r); any = true; } });
  if (partial) {
    const r = partial.row, w = r.w * partial.frac;
    addQuad(done, quad(mdl, L, r.fr, r.x0 + r.w - w, r.y, w, mdl.rho, 0.04)); any = true;
  }
  if (any) { g.save(); g.clip(done); g.drawImage(layers.full, 0, 0); g.restore(); }
  const m = mdl.marks[pos];
  if (!partial && m && m.type === 'row' && !m.measure) {
    const cur = new Path2D(); addQuad(cur, quad(mdl, L, m.fr, m.x0, m.y, m.w, m.h, 0.04));
    g.save(); g.clip(cur); g.globalAlpha = 0.9; g.drawImage(layers.full, 0, 0); g.restore(); g.globalAlpha = 1;
  }
}

function tinted(sil, color) {
  const c = offscreen(sil.width, sil.height), g = c.getContext('2d');
  g.drawImage(sil, 0, 0); g.globalCompositeOperation = 'source-in'; g.fillStyle = color; g.fillRect(0, 0, c.width, c.height);
  return c;
}
const pencil = () => (T.isDark() ? '#f3eadc' : '#2b241f');

/* A live view in `wrap`: the canvas, the marker on the round being knitted, confetti and a tap-to-see popover.
   opts: { maxHeight, onJump(i), describe(i) → html }. */
function view(wrap, opts) {
  const o = Object.assign({ maxHeight: 360, pad: 8 }, opts || {});
  const cv = document.createElement('canvas'), fx = document.createElement('canvas');
  const here = document.createElement('div'), tip = document.createElement('div');
  cv.className = 'g-cv'; fx.className = 'g-fx'; here.className = 'g-here'; tip.className = 'g-tip';
  cv.setAttribute('role', 'img'); fx.setAttribute('aria-hidden', 'true'); here.setAttribute('aria-hidden', 'true'); tip.hidden = true;
  wrap.append(cv, fx, here, tip);
  let mdl = null, plan = null, pos = 0, L = null, layers = null, raf = 0, confetti = 0, width = 0;

  function relayout() {
    if (!mdl) return;
    width = wrap.clientWidth || width || 320;
    L = layoutFor(mdl, width, o.maxHeight, o.pad);
    [cv, fx].forEach(c => { c.width = Math.round(L.cssW * L.dpr); c.height = Math.round(L.cssH * L.dpr); c.style.width = L.cssW + 'px'; c.style.height = L.cssH + 'px'; });
    const p = paint(mdl, L);
    layers = { full: p.full, sil: p.sil, tint: tinted(p.sil, pencil()) };
  }
  function draw(partial) { if (layers) compose(cv.getContext('2d'), mdl, L, layers, pos, partial); }
  function place() {
    const m = mdl && mdl.marks[pos];
    if (!m || !L) { here.hidden = true; return; }
    here.hidden = false;
    let x0 = m.x0, y = m.y, w = m.w, h = m.h || 0, fr = mdl.frames[m.fr || 'body'];
    if (m.type === 'all') { const b = mdl.bbox; fr = mdl.frames.body; x0 = b.minX; y = b.minY; w = b.maxX - b.minX; h = b.maxY - b.minY; }
    const [gx, gy] = toG(fr, x0, y);
    here.className = 'g-here ' + m.type + (m.measure ? ' measure' : '');
    here.style.left = (L.ox + gx * L.scale) + 'px'; here.style.top = (L.oy + gy * L.scale) + 'px';
    here.style.width = Math.max(4, w * L.scale) + 'px'; here.style.height = (h * L.scale) + 'px';
    here.style.transform = `rotate(${fr.a}rad)`;
  }
  function describe() {
    const t = plan && plan[Math.min(pos, plan.length - 1)];
    cv.setAttribute('aria-label', !t ? 'Genseren' : pos >= plan.length ? 'Genseren, ferdig strikket.' : `Genseren slik den ser ut nå. Du er på ${t.part.toLowerCase()}${t.n ? ', omgang ' + t.n : ''}.`);
  }

  // Tap or click a round to see what it is, and jump to it.
  function hit(X, Y) {
    const gx = (X - L.ox) / L.scale, gy = (Y - L.oy) / L.scale;
    for (const name of (mdl.order ? mdl.order.slice().reverse() : ['body', 'V', 'H']).filter(n => mdl.frames[n])) {
      const fr = mdl.frames[name], c = Math.cos(fr.a), s = Math.sin(fr.a), dx = gx - fr.x, dy = gy - fr.y;
      const lx = dx * c + dy * s, ly = -dx * s + dy * c;
      const r = mdl.rows.find(rr => rr.fr === name && (rr.circle ? Math.hypot(lx - rr.circle.cx, ly - rr.circle.cy) <= rr.circle.r
        : ly >= rr.y && ly < rr.y + mdl.rho && lx >= rr.x0 && lx < rr.x0 + rr.w));
      if (r) return r;
    }
    return null;
  }
  cv.addEventListener('click', e => {
    if (!mdl) return;
    const b = cv.getBoundingClientRect(), X = e.clientX - b.left, Y = e.clientY - b.top, r = hit(X, Y);
    if (!r) { tip.hidden = true; return; }
    tip.innerHTML = (o.describe ? o.describe(r.i) : '') + (r.i !== pos && o.onJump ? `<button type="button" data-gjump="${r.i}">Hopp hit</button>` : '');
    tip.hidden = false;
    tip.style.left = Math.min(Math.max(8, X - 90), L.cssW - 188) + 'px';
    tip.style.top = (Y + 14 + 90 > L.cssH ? Y - 14 - tip.offsetHeight : Y + 14) + 'px';
  });
  tip.addEventListener('click', e => { const b = e.target.closest('[data-gjump]'); if (b) { tip.hidden = true; o.onJump(+b.dataset.gjump); } });
  document.addEventListener('click', e => { if (!wrap.contains(e.target)) tip.hidden = true; });

  let rT = 0;
  const ro = window.ResizeObserver ? new ResizeObserver(() => {
    if (!mdl || Math.abs(wrap.clientWidth - width) < 2) return;
    clearTimeout(rT); rT = setTimeout(() => { relayout(); draw(); place(); }, 120);
  }) : null;
  if (ro) ro.observe(wrap);
  const onTheme = () => { if (layers) { layers.tint = tinted(layers.sil, pencil()); draw(); } };
  document.addEventListener('tella:theme', onTheme);

  return {
    /* Show a model at a task. With animate, a forward step by one round fills that round in, right to left. */
    set(m, p, at, animate) {
      const fresh = !mdl || m.key !== mdl.key || !wrap.clientWidth || Math.abs(wrap.clientWidth - width) >= 2;
      mdl = m; plan = p; tip.hidden = true;
      if (fresh) relayout();
      cancelAnimationFrame(raf);
      const row = animate && at === pos + 1 && !reduced() ? mdl.rows.find(r => r.i === pos) : null;
      if (!row) { pos = at; draw(); place(); describe(); return; }
      here.hidden = true;
      const t0 = performance.now(), D = Math.min(700, 180 + row.w * 2.2);
      const step = now => {
        const f = Math.min(1, (now - t0) / D), e = 1 - Math.pow(1 - f, 3);
        draw({ row, frac: e });
        if (f < 1) raf = requestAnimationFrame(step); else { pos = at; draw(); place(); describe(); }
      };
      raf = requestAnimationFrame(step);
    },
    /* Confetti of little stitches in the sweater's colours, from where a task sits. */
    celebrate(i) {
      if (!mdl || !L || reduced()) return;
      const m = mdl.marks[i] || { type: 'all' };
      let cx = L.cssW / 2, cy = L.cssH / 2;
      if (m.type !== 'all') { const [gx, gy] = toG(mdl.frames[m.fr], m.x0 + m.w / 2, m.y + (m.h || 0) / 2); cx = L.ox + gx * L.scale; cy = L.oy + gy * L.scale; }
      const cols = Object.values(mdl.colors).concat(['#d99a2b', '#b03a2e', '#4f6a2c']);
      const parts = Array.from({ length: 90 }, () => {
        const a = -Math.PI / 2 + (Math.random() - 0.5) * Math.PI * 1.3, v = 2.2 + Math.random() * 4.2;
        return { x: cx, y: cy, vx: Math.cos(a) * v, vy: Math.sin(a) * v, r: Math.random() * 6, vr: (Math.random() - 0.5) * 0.3, c: cols[(Math.random() * cols.length) | 0], s: 3 + Math.random() * 3 };
      });
      const g = fx.getContext('2d'), t0 = performance.now();
      cancelAnimationFrame(confetti);
      const tick = now => {
        const t = (now - t0) / 1600;
        g.setTransform(L.dpr, 0, 0, L.dpr, 0, 0); g.clearRect(0, 0, L.cssW, L.cssH);
        if (t >= 1) return;
        g.globalAlpha = Math.min(1, 2.4 * (1 - t));
        g.lineWidth = 1.7; g.lineCap = 'round';
        parts.forEach(q => {
          q.x += q.vx; q.y += q.vy; q.vy += 0.16; q.vx *= 0.99; q.r += q.vr;
          g.save(); g.translate(q.x, q.y); g.rotate(q.r); g.strokeStyle = q.c;
          g.beginPath(); g.moveTo(-q.s / 2, -q.s / 2); g.lineTo(0, q.s / 2); g.lineTo(q.s / 2, -q.s / 2); g.stroke();   // a little V
          g.restore();
        });
        confetti = requestAnimationFrame(tick);
      };
      confetti = requestAnimationFrame(tick);
    },
    destroy() { cancelAnimationFrame(raf); cancelAnimationFrame(confetti); if (ro) ro.disconnect(); document.removeEventListener('tella:theme', onTheme); wrap.innerHTML = ''; },
  };
}

/* A still picture (Min side): the ghost and what is knitted, no marker. */
function still(canvas, mdl, pos, cssW, maxH) {
  const L = layoutFor(mdl, cssW, maxH, 4);
  canvas.width = Math.round(L.cssW * L.dpr); canvas.height = Math.round(L.cssH * L.dpr);
  canvas.style.width = L.cssW + 'px'; canvas.style.height = L.cssH + 'px';
  const p = paint(mdl, L);
  compose(canvas.getContext('2d'), mdl, L, { full: p.full, tint: tinted(p.sil, pencil()) }, pos, null);
}

// ─── milestones ──────────────────────────────────────────────────────────────────────────────────────

/* The merker on the way, each reached when task `at` is done. */
function milestones(pattern, plan) {
  return pattern.kind === 'lue' ? hatMilestones(pattern, plan) : pattern.kind === 'votter' ? mittenMilestones(pattern, plan) : pattern.kind === 'sokker' ? sockMilestones(pattern, plan) : sweaterMilestones(pattern, plan);
}
function sockMilestones(pattern, plan) {
  const out = [], cw = pattern.colorwork;
  const first = pred => plan.findIndex(pred);
  const last = pred => { for (let i = plan.length - 1; i >= 0; i--) if (pred(plan[i])) return i; return -1; };
  const add = (id, label, cheer, at) => { if (at >= 0 && !out.some(m => m.at === at)) out.push({ id, label, cheer, at }); };
  add('opp', 'Lagt opp', 'Lagt opp! Den første sokken er i gang.', first(t => t.title === 'Legg opp'));
  add('mansjett', 'Mansjetten', 'Mansjetten er ferdig. Nå kommer leggen.', last(t => t.piece === 'sokk1' && t.phase === 'mansjett'));
  if (cw && cw.name) add('navn', `«${cw.name.text}»`, `«${cw.name.text}» er strikket inn!`, last(t => t.cw && t.cw.nRow != null && t.piece === 'sokk1'));
  add('klaff', 'Hælklaffen', 'Hælklaffen er ferdig. Nå skal hælen felles.', last(t => t.piece === 'sokk1' && /^Hælklaff/.test(t.title)));
  add('hael', 'Hælen', 'Hælen er snudd! Det vanskeligste er gjort.', last(t => t.piece === 'sokk1' && /^Hælfelling/.test(t.title)));
  add('kile', 'Kilen', 'Kilen er ferdig. Nå er det bare foten igjen.', last(t => t.piece === 'sokk1' && t.title === 'Kilefelling'));
  add('sokk1', 'Første sokk', 'Den første sokken er ferdig! Nå den andre.', first(t => t.off && t.piece === 'sokk1'));
  add('hael2', 'Andre hæl', 'Den andre hælen er snudd. Godt jobbet!', last(t => t.piece === 'sokk2' && /^Hælfelling/.test(t.title)));
  add('sokk2', 'Andre sokk', 'Den andre sokken er ferdig. Et helt par!', first(t => t.off && t.piece === 'sokk2'));
  add('ferdig', 'Ferdig', 'Ferdig! Nå blir det varme føtter.', plan.length - 1);
  return out.sort((a, b) => a.at - b.at);
}
function mittenMilestones(pattern, plan) {
  const out = [], cw = pattern.colorwork;
  const first = pred => plan.findIndex(pred);
  const last = pred => { for (let i = plan.length - 1; i >= 0; i--) if (pred(plan[i])) return i; return -1; };
  const add = (id, label, cheer, at) => { if (at >= 0 && !out.some(m => m.at === at)) out.push({ id, label, cheer, at }); };
  add('opp', 'Lagt opp', 'Lagt opp! Den første votten er i gang.', first(t => t.title === 'Legg opp'));
  add('mansjett', 'Mansjetten', 'Mansjetten er ferdig. Nå kommer handen.', last(t => t.piece === 'vottH' && t.phase === 'mansjett'));
  add('aapning', 'Tommelåpningen', 'Tommelåpningen er strikket. Hjelpetråden holder plassen til tommelen.', first(t => t.title === 'Tommelåpning'));
  if (cw && cw.name) add('navn', `«${cw.name.text}»`, `«${cw.name.text}» er strikket inn!`, last(t => t.cw && t.cw.nRow != null && t.piece === 'vottH'));
  add('topp', 'Toppen', 'Toppen er trukket sammen. Nå bare tommelen!', first(t => t.off && t.piece === 'vottH'));
  add('vott1', 'Høyre vott', 'Høyre vott er ferdig! Nå den andre.', first(t => t.off && t.piece === 'tommelH'));
  add('aapning2', 'Andre tommelåpning', 'Tommelåpningen på venstre vott, speilvendt. Godt jobbet!', last(t => t.title === 'Tommelåpning'));
  add('vott2', 'Venstre vott', 'Venstre vott er ferdig. Et helt par!', first(t => t.off && t.piece === 'tommelV'));
  add('ferdig', 'Ferdig', 'Ferdig! Nå blir det varme hender.', plan.length - 1);
  return out.sort((a, b) => a.at - b.at);
}
function hatMilestones(pattern, plan) {
  const out = [], cw = pattern.colorwork;
  const first = pred => plan.findIndex(pred);
  const last = pred => { for (let i = plan.length - 1; i >= 0; i--) if (pred(plan[i])) return i; return -1; };
  const add = (id, label, cheer, at) => { if (at >= 0 && !out.some(m => m.at === at)) out.push({ id, label, cheer, at }); };
  add('opp', 'Lagt opp', 'Lagt opp! Nå er det i gang.', first(t => t.title === 'Legg opp'));
  add('bremm', 'Bremmen', 'Bremmen er ferdig. Nå begynner selve luen!', last(t => t.phase === 'bremm'));
  if (cw) {
    add('bord', 'Mønsterbordet', 'Første omgang av mønsterbordet. Hold høyst to farger på hver omgang!', first(t => t.cw));
    if (cw.name) add('navn', `«${cw.name.text}»`, `«${cw.name.text}» er strikket inn!`, last(t => t.cw && t.cw.nRow != null));
    add('bordferdig', 'Bordet ferdig', 'Mønsterbordet er ferdig. Så pent!', last(t => t.cw));
  }
  const body = plan.filter(t => t.phase === 'lue' && t.kind === 'round');
  if (body.length > 10) add('halv', 'Halve luen', 'Halvveis i luen!', body[Math.floor(body.length / 2) - 1].i);
  add('topp', 'Toppen', 'Første felling! Nå går det fort mot toppen.', first(t => t.phase === 'krone' && t.title === 'Fellingsomgang'));
  add('samlet', 'Trukket sammen', 'Toppen er trukket sammen. Luen er strikket!', first(t => t.title === 'Trekk sammen toppen'));
  add('dusk', 'Dusken', 'Dusken er på! Nå er det en skikkelig lue.', first(t => t.title === 'Dusken'));
  add('ferdig', 'Ferdig', 'Ferdig! Nå kan den varme et hode.', plan.length - 1);
  return out.sort((a, b) => a.at - b.at);
}
function sweaterMilestones(pattern, plan) {
  const out = [], cw = pattern.colorwork;
  const first = pred => plan.findIndex(pred);
  const last = pred => { for (let i = plan.length - 1; i >= 0; i--) if (pred(plan[i])) return i; return -1; };
  const add = (id, label, cheer, at) => { if (at >= 0 && !out.some(m => m.at === at)) out.push({ id, label, cheer, at }); };
  add('opp', 'Lagt opp', 'Lagt opp! Nå er det i gang.', first(t => t.title === 'Legg opp'));
  add('hals', 'Halskanten', 'Halskanten er ferdig. Nå begynner bærestykket.', last(t => t.phase === 'hals'));
  add('okning', 'Første økning', 'Første økning! Nå vokser genseren for hver omgang.', first(t => /^Økeomgang/.test(t.title)));
  const yoke = plan.filter(t => t.piece === 'kropp' && t.phase === 'baerestykke' && t.kind === 'round');
  if (yoke.length > 8) add('halvbs', 'Halve bærestykket', 'Halvveis i bærestykket!', yoke[Math.floor(yoke.length / 2) - 1].i);
  add('delt', 'Delt', 'Delt til bol og ermer! Nå ser det ut som en genser.', first(t => t.title === 'Del til bol og ermer'));
  if (cw) {
    add('bord', 'Mønsterbordet', 'Første omgang av mønsterbordet. Hold høyst to farger på hver omgang!', first(t => t.cw && t.cw.where === 'body'));
    if (cw.name && cw.nameChart) add('navn', `«${cw.name.text}»`, `«${cw.name.text}» er strikket inn!`, last(t => t.cw && t.cw.where === 'body' && t.cw.nRow === cw.nameChart.h - 1));
    add('bordferdig', 'Bordet ferdig', 'Mønsterbordet er ferdig. Så pent!', last(t => t.cw && t.cw.where === 'body'));
  }
  const body = plan.filter(t => t.piece === 'kropp' && t.phase === 'bol' && t.kind === 'round');
  if (body.length > 8) add('halvbol', 'Halve bolen', 'Halvveis i bolen!', body[Math.floor(body.length / 2) - 1].i);
  add('bol', 'Bolen', 'Bolen er ferdig! To ermer igjen.', first(t => t.off && t.piece === 'kropp'));
  add('ermeV', 'Venstre erme', 'Venstre erme er ferdig. Ett igjen!', first(t => t.off && t.piece === 'ermeV'));
  add('ermeH', 'Høyre erme', 'Begge ermene er ferdige!', first(t => t.off && t.piece === 'ermeH'));
  add('ferdig', 'Ferdig', 'Ferdig strikket! Tella er stolt av deg.', plan.length - 1);
  return out.sort((a, b) => a.at - b.at);
}

// ─── knitting stats ──────────────────────────────────────────────────────────────────────────────────
// project.track = { d: { 'YYYY-MM-DD': [rounds, stitches, timed seconds, timed stitches] }, t: last step (ms), l: the
// last step's [day, stitches, seconds] so a step back can take it out }. A round counts towards the pace when it took
// 15 s – 25 min since the one before; longer is a break.

const day = d => d.toLocaleDateString('sv-SE');

function track(p, plan, from, to) {
  const tr = p.track = p.track || { d: {} };
  const now = Date.now(), key = day(new Date(now)), e = tr.d[key] = tr.d[key] || [0, 0, 0, 0];
  if (to > from) {
    let rounds = 0, sts = 0;
    for (let j = from; j < to; j++) { const t = plan[j]; if (!t) continue; if (knits(t)) rounds++; sts += worked(t); }
    const dt = tr.t ? (now - tr.t) / 1000 : Infinity;
    e[0] += rounds; e[1] += sts;
    if (to - from === 1 && rounds && dt >= 15 && dt <= 1500) { e[2] = Math.round(e[2] + dt); e[3] += sts; tr.l = [key, sts, Math.round(dt)]; }
    else tr.l = [key, sts, 0];
    tr.t = now;
  } else if (to < from) {
    for (let j = to; j < from; j++) { const t = plan[j]; if (!t) continue; if (knits(t)) e[0] = Math.max(0, e[0] - 1); e[1] = Math.max(0, e[1] - worked(t)); }
    if (tr.l && tr.l[0] === key && tr.l[2]) { e[2] = Math.max(0, e[2] - tr.l[2]); e[3] = Math.max(0, e[3] - tr.l[1]); }
    tr.l = null;
  }
}

function stats(p, plan, pattern) {
  const pos = Math.min(p.pos || 0, plan.length);
  let total = 0, done = 0;
  plan.forEach((t, i) => { const s = worked(t); total += s; if (i < pos) done += s; });
  const tr = p.track || { d: {} }, d = tr.d || {};
  const today = d[day(new Date())] || [0, 0, 0, 0];
  let streak = 0;
  const c = new Date();
  if (!(d[day(c)] && d[day(c)][0] > 0)) c.setDate(c.getDate() - 1);
  while (d[day(c)] && d[day(c)][0] > 0) { streak++; c.setDate(c.getDate() - 1); }
  let secs = 0, tsts = 0;
  Object.keys(d).forEach(key => { secs += d[key][2] || 0; tsts += d[key][3] || 0; });
  const pace = secs >= 300 && tsts > 0 ? tsts / (secs / 60) : null;      // stitches a minute, once 5 minutes are timed
  const left = total - done;
  const metres = pattern.materials && pattern.materials.metres;
  return {
    total, done, left, pct: total ? done / total : 0, today: { rounds: today[0], sts: today[1] }, streak, pace,
    minutesLeft: left / (pace || 25), estimated: !pace,                    // 25 stitches a minute until we know yours
    yarn: metres ? Math.round(metres * done / Math.max(1, total) / 5) * 5 : null, yarnTotal: metres || null,
    idleDays: tr.t ? Math.floor((Date.now() - tr.t) / 864e5) : null,
  };
}

/* Rounds (and short rows) from task `from` up to and including task `to`. */
function roundsBetween(plan, from, to) { let n = 0; for (let j = from; j <= to && j < plan.length; j++) if (knits(plan[j])) n++; return n; }

window.TellaGenser = { model, view, still, milestones, track, stats, roundsBetween, PLAIN };
})();
