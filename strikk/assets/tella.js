/* Tella · shared UI (tella.js)
 * Tella the villsau as SVG (moods), the stitch renderer every ornament is drawn with, the motif charts,
 * the page chrome (ribbon, header, footer, theme), safe storage and small DOM helpers. window.Tella.
 */
(function () {
'use strict';

const INK = '#2b241f';
const C = {
  fleece: '#f4eadb', fleeceShade: '#dccbb3', face: '#3e2d25', muzzle: '#5e4538', horn: '#dcc49f', hornShade: '#b89f78',
  earIn: '#cf9387', red: '#b03a2e', cream: '#fff7ec', blush: '#ee8f79', brass: '#d9a640',
};

// ─── Tella ─────────────────────────────────────────────────────────────────────────────────────────────

const circles = (list, attrs) => list.map(([x, y, r]) => `<circle cx="${x}" cy="${y}" r="${r}" ${attrs}/>`).join('');
// Draw a cluster twice (outlined underneath, flat on top) so only its outer edge gets the ink line.
const outlined = (list, fill, w) => `<g fill="${fill}" stroke="${INK}" stroke-width="${w}">${circles(list, '')}</g><g fill="${fill}">${circles(list, '')}</g>`;

function eyes(mood) {
  const L = 100, R = 140, Y = 98;
  if (mood === 'fornoyd') {
    return `<g fill="none" stroke="${C.cream}" stroke-width="4.5" stroke-linecap="round"><path d="M89 101 Q${L} 88 111 101"/><path d="M129 101 Q${R} 88 151 101"/></g>`;
  }
  const big = mood === 'oi' ? 13.5 : 12;
  const pr = mood === 'oi' ? 4.6 : 6.6;
  const [dx, dy] = mood === 'teller' ? [-1.5, 4.5] : mood === 'oi' ? [0, 0] : [1, 1.2];
  const one = (x) => `<circle cx="${x}" cy="${Y}" r="${big}" fill="${C.cream}" stroke="${INK}" stroke-width="2"/>` +
    `<circle cx="${x + dx}" cy="${Y + dy}" r="${pr}" fill="${INK}"/><circle cx="${x + dx + 2.3}" cy="${Y + dy - 2.6}" r="2.2" fill="${C.cream}"/>`;
  let lids = '';
  if (mood === 'teller') {
    const lid = (x) => `<path d="M${x - 12.6} ${Y - 2} A12.6 12.6 0 0 1 ${x + 12.6} ${Y - 2} Z" fill="${C.face}"/><path d="M${x - 12} ${Y - 2} L${x + 12} ${Y - 2}" stroke="${INK}" stroke-width="2.6" stroke-linecap="round"/>`;
    lids = lid(L) + lid(R);
  }
  return `<g class="blink">${one(L)}${one(R)}${lids}</g>`;
}

function mouth(mood) {
  if (mood === 'oi') return `<ellipse cx="120" cy="144" rx="6.5" ry="7.5" fill="${INK}"/><ellipse cx="120" cy="147.5" rx="3.6" ry="2.6" fill="${C.earIn}"/>`;
  if (mood === 'fornoyd') return `<path d="M106 138 Q120 155 134 138 Q120 146 106 138 Z" fill="${INK}" stroke="${INK}" stroke-width="2.5" stroke-linejoin="round"/>`;
  if (mood === 'teller') return `<path d="M113 143 Q120 145.5 127 142" fill="none" stroke="${INK}" stroke-width="3.2" stroke-linecap="round"/>`;
  return `<path d="M108 139 Q120 150 132 139" fill="none" stroke="${INK}" stroke-width="3.6" stroke-linecap="round"/>`;
}

/* Tella as an SVG string. mood: glad | teller | oi | fornoyd | sover. mini: head only (logo, favicon). */
function face(opts) {
  const o = Object.assign({ mood: 'glad', scarf: true, glasses: null, mini: false, animate: true, title: 'Tella, en villsau' }, opts || {});
  const glasses = o.glasses == null ? o.mood === 'teller' : o.glasses;
  const ear = o.mood === 'oi' ? 4 : 18;
  const parts = [];
  if (!o.mini) {
    // Shoulders: a cloud of fleece.
    parts.push(outlined([[50, 204, 34], [84, 184, 34], [120, 178, 36], [156, 184, 34], [190, 204, 34], [34, 240, 30], [206, 240, 30], [120, 236, 60]], C.fleece, 8));
    parts.push(`<g fill="none" stroke="${C.fleeceShade}" stroke-width="3.2" stroke-linecap="round"><path d="M58 216 q8 -9 17 0"/><path d="M90 206 q8 -9 17 0"/><path d="M140 210 q8 -9 17 0"/><path d="M170 222 q8 -9 17 0"/><path d="M110 228 q8 -9 17 0"/></g>`);
    if (o.scarf) {
      // A kofte-red scarf with a row of cream stitches and a hanging end.
      parts.push(`<path d="M146 186 L156 236 L178 230 L166 184 Z" fill="${C.red}" stroke="${INK}" stroke-width="3.5" stroke-linejoin="round"/>`);
      parts.push(`<g stroke="${C.cream}" stroke-width="2.4" stroke-linecap="round"><path d="M159 233 l-1 7"/><path d="M165 231.5 l-1 7"/><path d="M171 230 l-1 7"/><path d="M177 228.5 l-1 7"/></g>`);
      parts.push(`<path d="M64 168 C92 186 148 186 176 168 L181 186 C150 208 90 208 59 186 Z" fill="${C.red}" stroke="${INK}" stroke-width="3.5" stroke-linejoin="round"/>`);
      const vs = [];
      for (let i = 0; i < 9; i++) {
        const t = (i + 0.5) / 9, x = 66 + t * 108, y = 186 + Math.sin(t * Math.PI) * 11;
        vs.push(`<path d="M${(x - 3.2).toFixed(1)} ${(y - 3).toFixed(1)} L${x.toFixed(1)} ${(y + 2).toFixed(1)} L${(x + 3.2).toFixed(1)} ${(y - 3).toFixed(1)}"/>`);
      }
      parts.push(`<g fill="none" stroke="${C.cream}" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round">${vs.join('')}</g>`);
    }
  }
  const head = [];
  // Horns: small curled villsau horns behind the ears.
  const horn = (d) => `<path d="${d}" fill="none" stroke="${INK}" stroke-width="20" stroke-linecap="round"/><path d="${d}" fill="none" stroke="${C.horn}" stroke-width="12.5" stroke-linecap="round"/>`;
  head.push(horn('M92 64 C70 48 46 56 48 80 C50 97 70 99 73 86'));
  head.push(horn('M148 64 C170 48 194 56 192 80 C190 97 170 99 167 86'));
  head.push(`<g fill="none" stroke="${C.hornShade}" stroke-width="2.4" stroke-linecap="round"><path d="M64 57 l3 9"/><path d="M53 66 l8 5"/><path d="M176 57 l-3 9"/><path d="M187 66 l-8 5"/></g>`);
  // Ears.
  head.push(`<g transform="rotate(${ear} 82 104)"><ellipse cx="60" cy="104" rx="24" ry="10.5" fill="${C.face}" stroke="${INK}" stroke-width="4"/><ellipse cx="57" cy="104" rx="14" ry="5" fill="${C.earIn}"/></g>`);
  head.push(`<g transform="rotate(${-ear} 158 104)"><ellipse cx="180" cy="104" rx="24" ry="10.5" fill="${C.face}" stroke="${INK}" stroke-width="4"/><ellipse cx="183" cy="104" rx="14" ry="5" fill="${C.earIn}"/></g>`);
  // Head.
  head.push(`<path d="M120 54 C151 54 166 74 163 101 C160 127 146 149 120 155 C94 149 80 127 77 101 C74 74 89 54 120 54 Z" fill="${C.face}" stroke="${INK}" stroke-width="4"/>`);
  head.push(`<ellipse cx="120" cy="133" rx="25" ry="18.5" fill="${C.muzzle}"/>`);
  head.push(`<g fill="none" stroke="${INK}" stroke-width="3" stroke-linecap="round"><path d="M109 127 q3.5 3.5 7 0"/><path d="M124 127 q3.5 3.5 7 0"/></g>`);
  head.push(`<circle cx="93" cy="121" r="7.5" fill="${C.blush}" opacity=".42"/><circle cx="147" cy="121" r="7.5" fill="${C.blush}" opacity=".42"/>`);
  if (o.mood === 'sover') {
    head.push(`<g fill="none" stroke="${C.cream}" stroke-width="4" stroke-linecap="round"><path d="M90 100 Q100 106 110 100"/><path d="M130 100 Q140 106 150 100"/></g>`);
    head.push(`<path d="M113 142 Q120 145 127 142" fill="none" stroke="${INK}" stroke-width="3" stroke-linecap="round"/>`);
  } else {
    head.push(eyes(o.mood));
    head.push(mouth(o.mood));
  }
  if (glasses) {
    head.push(`<g fill="${C.cream}" fill-opacity=".1" stroke="${C.brass}" stroke-width="3.4"><circle cx="100" cy="99" r="16.5"/><circle cx="140" cy="99" r="16.5"/></g>`);
    head.push(`<g fill="none" stroke="${C.brass}" stroke-width="3.2" stroke-linecap="round"><path d="M116.5 97 Q120 93 123.5 97"/><path d="M83.6 96 L74 92"/><path d="M156.4 96 L166 92"/></g>`);
  }
  // The forelock: a fringe of fleece over the forehead.
  head.push(outlined([[97, 62, 15], [112, 52, 16], [128, 52, 16], [143, 62, 15], [120, 63, 13]], C.fleece, 7.5));
  head.push(`<g fill="none" stroke="${C.fleeceShade}" stroke-width="2.6" stroke-linecap="round"><path d="M104 60 q6 -6 12 0"/><path d="M124 60 q6 -6 12 0"/></g>`);
  if (o.mood === 'oi') head.push(`<g stroke="${INK}" stroke-width="3.4" stroke-linecap="round"><path d="M38 44 l9 9"/><path d="M30 64 l12 2"/><path d="M202 44 l-9 9"/><path d="M210 64 l-12 2"/></g>`);
  if (o.mood === 'sover') head.push(`<g fill="${INK}" font-family="Figtree, sans-serif" font-weight="800"><text x="172" y="54" font-size="20">z</text><text x="188" y="36" font-size="15">z</text></g>`);
  const vb = o.mini ? '34 30 172 136' : '0 0 240 240';
  const anim = o.animate ? ' class="bob"' : '';
  return `<svg class="tella-svg" viewBox="${vb}" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="${o.title}"><title>${o.title}</title>${parts.join('')}<g${anim}>${head.join('')}</g></svg>`;
}

// A ball of yarn with two needles, for the hero and empty states.
let ballSeq = 0;
function ball(opts) {
  const o = Object.assign({ color: C.red, needles: true }, opts || {});
  const dark = shade(o.color, -0.28), light = shade(o.color, 0.18);
  const strands = [];
  for (let i = 0; i < 7; i++) {
    const a = -60 + i * 20;
    strands.push(`<ellipse cx="60" cy="60" rx="${46 - i * 1.5}" ry="${16 + i * 4}" transform="rotate(${a} 60 60)"/>`);
  }
  const needles = !o.needles ? '' : `<g stroke-linecap="round"><path d="M18 18 L96 92" stroke="${INK}" stroke-width="7"/><path d="M18 18 L96 92" stroke="#c9b38c" stroke-width="4"/><circle cx="16" cy="16" r="6" fill="${C.brass}" stroke="${INK}" stroke-width="2.5"/>
    <path d="M104 22 L30 98" stroke="${INK}" stroke-width="7"/><path d="M104 22 L30 98" stroke="#c9b38c" stroke-width="4"/><circle cx="106" cy="20" r="6" fill="${C.brass}" stroke="${INK}" stroke-width="2.5"/></g>`;
  const id = 'tb' + (++ballSeq);
  return `<svg viewBox="0 0 120 120" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><defs><clipPath id="${id}"><circle cx="60" cy="62" r="42"/></clipPath></defs>${needles}<circle cx="60" cy="62" r="44" fill="${o.color}" stroke="${INK}" stroke-width="4"/><g fill="none" stroke="${dark}" stroke-width="2.6" clip-path="url(#${id})">${strands.join('')}</g><path d="M30 44 Q44 30 62 28" fill="none" stroke="${light}" stroke-width="4" stroke-linecap="round" opacity=".8"/></svg>`;
}

// ─── stitches ────────────────────────────────────────────────────────────────────────────────────────

function hexToRgb(h) { const n = parseInt(h.replace('#', ''), 16); return [(n >> 16) & 255, (n >> 8) & 255, n & 255]; }
function shade(hex, amt) {
  const [r, g, b] = hexToRgb(hex);
  const f = (c) => Math.round(amt < 0 ? c * (1 + amt) : c + (255 - c) * amt);
  return '#' + [f(r), f(g), f(b)].map(v => v.toString(16).padStart(2, '0')).join('');
}

/* One repeat of a chart as an SVG of knitted V stitches. chart: rows of characters, colors: char → hex
   ('.' is the background yarn). w: stitch width in px; a stitch is 0.78 w tall, like real stockinette. */
let knitSeq = 0;
function knitSVG(chart, colors, w, opts) {
  const o = Object.assign({ valley: null }, opts || {});
  const pid = 'k' + (++knitSeq) + '_';
  const h = +(w * 0.78).toFixed(2);
  const rows = chart.length, cols = chart[0].length;
  const W = +(cols * w).toFixed(2), H = +(rows * h).toFixed(2);
  const used = {};
  chart.forEach(r => { for (const ch of r) used[ch] = 1; });
  const defs = Object.keys(used).map(ch => {
    const col = colors[ch] || colors['.'] || '#ccc';
    const st = shade(col, -0.3), hi = shade(col, 0.22);
    const leg = (cx, rot) => `<g transform="rotate(${rot} ${cx} ${h / 2})"><ellipse cx="${cx}" cy="${h / 2}" rx="${(w * 0.235).toFixed(2)}" ry="${(h * 0.63).toFixed(2)}" fill="${col}" stroke="${st}" stroke-width="${(w * 0.055).toFixed(2)}"/>` +
      `<ellipse cx="${(cx - w * 0.04).toFixed(2)}" cy="${(h * 0.38).toFixed(2)}" rx="${(w * 0.07).toFixed(2)}" ry="${(h * 0.26).toFixed(2)}" fill="${hi}" opacity=".55"/></g>`;
    return `<g id="${pid}${ch === '.' ? 'bg' : ch.charCodeAt(0)}">${leg(+(w * 0.3).toFixed(2), -24)}${leg(+(w * 0.7).toFixed(2), 24)}</g>`;
  }).join('');
  const valley = o.valley || shade(colors['.'] || '#888', -0.42);
  let body = '';
  chart.forEach((r, y) => {
    for (let x = 0; x < r.length; x++) {
      const ch = r[x];
      body += `<use href="#${pid}${ch === '.' ? 'bg' : ch.charCodeAt(0)}" x="${+(x * w).toFixed(2)}" y="${+(y * h).toFixed(2)}"/>`;
    }
  });
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}"><defs>${defs}</defs><rect width="${W}" height="${H}" fill="${valley}"/>${body}</svg>`;
}

const svgUrl = (svg) => `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;

/* A knitting diagram: one square per stitch, rows top to bottom, columns numbered from the right (the way a
   round is read), rows numbered down the right side. colors: char → hex ('.' = main colour). */
function chartSVG(rows, colors, opts) {
  const o = Object.assign({ cell: 12, numbers: true, every: 5 }, opts || {});
  const c = o.cell, h = rows.length, w = rows[0] ? rows[0].length : 0;
  const padR = o.numbers ? 26 : 2, padB = o.numbers ? 18 : 2;
  const W = w * c + padR, H = h * c + padB;
  let cells = '';
  rows.forEach((r, y) => { for (let x = 0; x < w; x++) cells += `<rect x="${x * c}" y="${y * c}" width="${c}" height="${c}" fill="${colors[r[x]] || colors['.'] || '#ccc'}"/>`; });
  let grid = '';
  for (let x = 0; x <= w; x++) grid += `<path d="M${x * c} 0 V${h * c}" stroke-width="${(w - x) % o.every === 0 ? 1.4 : 0.6}"/>`;
  for (let y = 0; y <= h; y++) grid += `<path d="M0 ${y * c} H${w * c}" stroke-width="${y % o.every === 0 ? 1.4 : 0.6}"/>`;
  let nums = '';
  if (o.numbers) {
    for (let x = 0; x < w; x++) { const n = w - x; if (n === 1 || n % o.every === 0) nums += `<text x="${x * c + c / 2}" y="${h * c + 13}" text-anchor="middle">${n}</text>`; }
    for (let y = 0; y < h; y++) { const n = y + 1; if (n === 1 || n % o.every === 0) nums += `<text x="${w * c + 6}" y="${y * c + c / 2 + 4}">${n}</text>`; }
  }
  // highlight: the row you are knitting, outlined in marigold with a pointer on the right.
  const r = o.highlight;
  const hl = r != null && r >= 0 && r < h
    ? `<rect x="-1.5" y="${r * c - 1.5}" width="${w * c + 3}" height="${c + 3}" rx="2" fill="none" stroke="#d99a2b" stroke-width="3"/><path d="M-12 ${r * c + c / 2 - 5} l8 5 l-8 5 z" fill="#d99a2b"/>` : '';
  return `<svg class="chart-svg" viewBox="-13 -2 ${W + 15} ${H + 4}" width="${W + 15}" height="${H + 4}" role="img" aria-label="Diagram, ${w} masker × ${h} omganger"><g>${cells}</g><g fill="none" stroke="rgba(0,0,0,.28)">${grid}</g><g font-family="Figtree, sans-serif" font-size="9.5" font-weight="700" fill="currentColor" opacity=".6">${nums}</g>${hl}</svg>`;
}

// Motif charts. Traditional elements (lus, tenner, ruter, the eight-petal rose), drawn for Tella.
const MOTIFS = {
  lus: ['a.....', '......', '...a..', '......'],
  tenner: ['..a...', '.aaa..', 'aaaaaa'],
  bolge: ['a.......', '.a.....a', '..a...a.', '...a.a..', '....a...'],
  ruter: ['....a...', '...a.a..', '..a...a.', '.a..b..a', 'a..bbb..', '.a..b..a', '..a...a.', '...a.a..', '....a...'],
  rose: [
    '....a.......a....',
    '....aa.....aa....',
    '....aaa...aaa....',
    '....aaaa.aaaa....',
    'aaaa.aaa.aaa.aaaa',
    '.aaaa.aa.aa.aaaa.',
    '..aaaa.a.a.aaaa..',
    '...aaaa...aaaa...',
    '........b........',
    '...aaaa...aaaa...',
    '..aaaa.a.a.aaaa..',
    '.aaaa.aa.aa.aaaa.',
    'aaaa.aaa.aaa.aaaa',
    '....aaaa.aaaa....',
    '....aaa...aaa....',
    '....aa.....aa....',
    '....a.......a....',
  ],
  sau: [
    '..............',
    '..aa.aa.......',
    '.aaaaaaaa.bb..',
    'aaaaaaaaaabbbb',
    'aaaaaaaaaabwbb',
    'aaaaaaaaaa.bb.',
    '.aaaaaaaa.....',
    '..b.b..b.b....',
    '..b.b..b.b....',
  ],
};
// Bands for dividers: built from motifs between solid lines.
const pad = (rows, w) => rows.map(r => r.padEnd(w, '.'));
const line = (w, ch) => ch.repeat(w);
const BANDS = {
  tella: () => [line(8, 'a'), line(8, '.')].concat(MOTIFS.bolge.map(r => r.replace(/a/g, 'b')), [line(8, '.'), line(8, 'a')]),
  kofte: () => [line(8, 'a'), line(8, '.'), '.a.a.a.a', line(8, '.')].concat(MOTIFS.ruter, [line(8, '.'), '.a.a.a.a', line(8, '.'), line(8, 'a')]),
  lus: () => [line(6, 'a'), line(6, '.')].concat(MOTIFS.lus, MOTIFS.lus, [line(6, '.'), line(6, 'a')]),
  tenner: () => MOTIFS.tenner.concat([line(6, '.')], MOTIFS.tenner.slice().reverse().map(r => r)),
  rose: () => [line(19, 'a'), line(19, '.')].concat(pad(MOTIFS.rose.map(r => '.' + r), 19).map(r => r.replace(/b/g, 'c')), [line(19, '.'), line(19, 'a')]),
};
const PALETTES = {
  kofte: { '.': '#f4ead9', a: '#b03a2e', b: '#1f3b5c', c: '#d99a2b' },
  fjord: { '.': '#f4ead9', a: '#1f3b5c', b: '#b03a2e', c: '#d99a2b' },
  natt: { '.': '#2c2620', a: '#d9604f', b: '#9bbbe0', c: '#e8b65a' },
  lyng: { '.': '#f4ead9', a: '#7d4c7b', b: '#4f6a2c', c: '#d99a2b' },
  ull: { '.': '#f4ead9', a: '#8a7a68', b: '#3e2d25', c: '#d99a2b', w: '#fff7ec' },
};

/* Paint a band on an element: Tella.knit.band(el, 'kofte', { palette, w }). */
function band(el, name, opts) {
  const o = Object.assign({ palette: 'kofte', w: 9 }, opts || {});
  const chart = typeof name === 'string' ? (BANDS[name] ? BANDS[name]() : MOTIFS[name]) : name;
  const pal = typeof o.palette === 'string' ? PALETTES[o.palette] : o.palette;
  const svg = knitSVG(chart, pal, o.w);
  const h = chart.length * o.w * 0.78;
  el.style.backgroundImage = svgUrl(svg);
  el.style.backgroundSize = `${chart[0].length * o.w}px ${h}px`;
  el.style.height = h + 'px';
  el.setAttribute('aria-hidden', 'true');
  return el;
}

// Paint every [data-band] element ("name palette w").
function paintBands(root) {
  (root || document).querySelectorAll('[data-band]').forEach(el => {
    const [name, palette, w] = el.dataset.band.split(/\s+/);
    const dark = isDark() && palette !== 'fixed';
    band(el, name, { palette: dark ? 'natt' : (palette || 'kofte'), w: +(w || 9) });
  });
}

// ─── icons ───────────────────────────────────────────────────────────────────────────────────────────

const ICONS = {
  sun: '<circle cx="12" cy="12" r="4.2"/><path d="M12 2.5v2.2M12 19.3v2.2M4.6 4.6l1.6 1.6M17.8 17.8l1.6 1.6M2.5 12h2.2M19.3 12h2.2M4.6 19.4l1.6-1.6M17.8 6.2l1.6-1.6"/>',
  moon: '<path d="M20 14.5A8.5 8.5 0 0 1 9.5 4a8.5 8.5 0 1 0 10.5 10.5Z"/>',
  print: '<path d="M7 9V3.5h10V9M7 17.5H5a2 2 0 0 1-2-2V11a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2v4.5a2 2 0 0 1-2 2h-2"/><path d="M7 14h10v6.5H7z"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  minus: '<path d="M5 12h14"/>',
  check: '<path d="m5 12.5 4.5 4.5L19 7.5"/>',
  x: '<path d="M6 6l12 12M18 6 6 18"/>',
  copy: '<rect x="8.5" y="8.5" width="12" height="12" rx="2"/><path d="M15.5 8.5V5a1.5 1.5 0 0 0-1.5-1.5H5A1.5 1.5 0 0 0 3.5 5v9A1.5 1.5 0 0 0 5 15.5h3.5"/>',
  arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  reset: '<path d="M4 12a8 8 0 1 0 2.4-5.7L4 8.5"/><path d="M4 3.5v5h5"/>',
  save: '<path d="M6 3.5h12v17l-6-4-6 4z"/>',
  sparkle: '<path d="M12 3.5l1.9 5.6 5.6 1.9-5.6 1.9L12 18.5l-1.9-5.6L4.5 11l5.6-1.9z"/>',
  trash: '<path d="M4 7h16M10 7V4.5h4V7M6.5 7l1 13h9l1-13"/>',
  download: '<path d="M12 4v11M7 10.5l5 5 5-5M5 20h14"/>',
  upload: '<path d="M12 20V9M7 13.5l5-5 5 5M5 4h14"/>',
  bolt: '<path d="M13 3 5 13.5h6L10 21l8-10.5h-6z"/>',
};
const icon = (name) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICONS[name] || ''}</svg>`;

// ─── helpers ─────────────────────────────────────────────────────────────────────────────────────────

const $ = (s, r) => (r || document).querySelector(s);
const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
// Pattern text: escape, **bold**, line breaks.
const rich = (s) => esc(s).replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>').replace(/\n/g, '<br>');

const store = {
  get(k, fallback) { try { const v = localStorage.getItem(k); return v == null ? fallback : JSON.parse(v); } catch (e) { return fallback; } },
  set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); return true; } catch (e) { return false; } },
  del(k) { try { localStorage.removeItem(k); } catch (e) { /* private mode */ } },
};

function isDark() {
  const t = document.documentElement.dataset.theme;
  if (t) return t === 'dark';
  return window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
}

// ─── chrome ──────────────────────────────────────────────────────────────────────────────────────────

const NAV = [
  { id: 'design', href: 'design.html', label: 'Verkstedet' },
  { id: 'regn', href: 'regn.html', label: 'Regnestua' },
  { id: 'logg', href: 'logg.html', label: 'Strikkeloggen' },
  { id: 'om', href: 'index.html#historien', label: 'Om Tella' },
];

function chrome() {
  const page = document.body.dataset.page || '';
  const head = $('[data-t-header]');
  if (head) {
    head.outerHTML = `<div class="t-ribbon">Tidlig konsept · <b>ikke lansert</b> · alt du ser her kan endre seg</div>
    <header class="t-header"><div class="wrap">
      <a class="t-logo" href="index.html" aria-label="Tella, til forsiden"><span class="mark">${face({ mini: true, title: 'Tella' })}</span><span class="word">Tella</span></a>
      <nav class="t-nav" aria-label="Tella">${NAV.map(n => `<a href="${n.href}"${n.id === page ? ' aria-current="page"' : ''}>${n.label}</a>`).join('')}</nav>
      <button class="t-theme" type="button" aria-label="Bytt mellom dag og kveld" title="Dag / kveld"></button>
    </div></header>`;
    const btn = $('.t-theme');
    const setIcon = () => { btn.innerHTML = icon(isDark() ? 'sun' : 'moon'); };
    setIcon();
    btn.addEventListener('click', () => {
      const next = isDark() ? 'light' : 'dark';
      document.documentElement.dataset.theme = next;
      store.set('tella.theme', next);
      setIcon();
      paintBands();
      document.dispatchEvent(new CustomEvent('tella:theme', { detail: next }));
    });
  }
  const foot = $('[data-t-footer]');
  if (foot) {
    foot.outerHTML = `<footer class="t-footer">
      <div class="band" data-band="kofte kofte 9"></div>
      <div class="inner"><div class="wrap">
        <div class="cols">
          <div><h4>Tella teller. Du strikker.</h4><p>Et strikkeverksted på norsk: oppskrifter som er regnet ut for deg og talt over før du legger opp. Tidlig konsept fra Slensvik, desember 2026.</p></div>
          <div><h4>Verkstedet</h4><ul><li><a href="design.html">Mønsterverkstedet</a></li><li><a href="regn.html">Regnestua</a></li><li><a href="logg.html">Strikkeloggen</a></li></ul></div>
          <div><h4>Om Tella</h4><ul><li><a href="index.html#historien">Historien</a></li><li><a href="index.html#veien">Veien videre</a></li><li><a href="modellprove.html">Modellprøven</a></li><li><a href="designsprak.html">Designspråket</a></li></ul></div>
        </div>
        <p class="fine">Ikke offentlig lansert. Oppskriftene er prototyper, og regnemotoren gjør foreløpig bare raglangensere. Det du lagrer, blir i denne nettleseren.</p>
      </div></div>
    </footer>`;
  }
  paintBands();
  // Follow the system's light/dark until the visitor picks one with the button.
  if (window.matchMedia) {
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    const onChange = () => {
      if (store.get('tella.theme', null)) return;
      document.documentElement.dataset.theme = mq.matches ? 'dark' : 'light';
      paintBands();
      const b = $('.t-theme'); if (b) b.innerHTML = icon(isDark() ? 'sun' : 'moon');
      document.dispatchEvent(new CustomEvent('tella:theme', { detail: document.documentElement.dataset.theme }));
    };
    if (mq.addEventListener) mq.addEventListener('change', onChange);
  }
}

window.Tella = { face, ball, knitSVG, chartSVG, svgUrl, band, paintBands, MOTIFS, BANDS, PALETTES, shade, icon, $, $$, esc, rich, store, isDark, chrome, colors: C };
document.addEventListener('DOMContentLoaded', chrome);
})();
