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
  heart: '<path d="M12 20s-7.5-4.6-7.5-10A4.3 4.3 0 0 1 12 7.4 4.3 4.3 0 0 1 19.5 10c0 5.4-7.5 10-7.5 10Z"/>',
  users: '<circle cx="9" cy="8.5" r="3.5"/><path d="M2.5 19.5c.8-3.6 3.4-5.5 6.5-5.5s5.7 1.9 6.5 5.5"/><path d="M15.5 5.2a3.5 3.5 0 0 1 0 6.6M17.5 14.3c2 .6 3.4 2.4 4 5.2"/>',
  cart: '<path d="M3 4h2.5l2.2 11h10.6l2.2-8H7"/><circle cx="9.5" cy="19.5" r="1.5"/><circle cx="17" cy="19.5" r="1.5"/>',
  logout: '<path d="M14 4h4.5A1.5 1.5 0 0 1 20 5.5v13a1.5 1.5 0 0 1-1.5 1.5H14"/><path d="M10 8l-4 4 4 4M6 12h10"/>',
  user: '<circle cx="12" cy="8" r="4"/><path d="M4.5 20c1-4 4-6 7.5-6s6.5 2 7.5 6"/>',
  camera: '<path d="M4.5 7.5h3l1.8-2.5h5.4l1.8 2.5h3a1.5 1.5 0 0 1 1.5 1.5v9a1.5 1.5 0 0 1-1.5 1.5h-15A1.5 1.5 0 0 1 3 18V9a1.5 1.5 0 0 1 1.5-1.5Z"/><circle cx="12" cy="13" r="3.6"/>',
  pencil: '<path d="M4 20l1.2-4.6L15.6 5a2 2 0 0 1 2.8 0l.6.6a2 2 0 0 1 0 2.8L8.6 18.8z"/><path d="M13.8 6.8l3.4 3.4"/>',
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

// ─── accounts ────────────────────────────────────────────────────────────────────────────────────────
// A Tella account keeps the knitter's projects and designs on the Tella service (ENEXT tella/server.py), so they
// follow her between phone and PC. The session is an HttpOnly cookie on api.slensvik.com; the page keeps only who
// is logged in (name, initials) to draw the header before the service has answered.

const API = (function () {
  let q = null;
  try { q = new URLSearchParams(location.search).get('api') || sessionStorage.getItem('tella.api'); } catch (e) { /* storage blocked */ }
  // QA only: a page served from this machine may talk to a Tella service on this machine. Never another site,
  // or a crafted link could send someone's password elsewhere.
  const local = /^(127\.0\.0\.1|localhost)$/.test(location.hostname);
  if (local && q && /^http:\/\/(127\.0\.0\.1|localhost):\d{2,5}\/tella$/.test(q)) {
    try { sessionStorage.setItem('tella.api', q); } catch (e) { /* fine */ }
    return q;
  }
  return 'https://api.slensvik.com/tella';
})();

const ACCT = 'tella.konto';
let me = store.get(ACCT, null);
const account = { get user() { return me; }, online: true, stats: null };

function setMe(u, reason) {
  const before = me && me.id;
  me = u ? { id: u.id, name: u.name, initials: u.initials, email: u.email, created: u.created } : null;
  if (me) store.set(ACCT, me); else store.del(ACCT);
  drawAccount();
  document.dispatchEvent(new CustomEvent('tella:account', { detail: { user: me, reason, changed: before !== (me && me.id) } }));
}

/* Talk to the Tella service. Resolves { ok, status, data }; a network failure rejects. */
async function api(path, o) {
  o = o || {};
  const init = { method: o.method || 'GET', credentials: 'include', headers: {} };
  if (o.body !== undefined) { init.body = JSON.stringify(o.body); init.headers['Content-Type'] = o.plain ? 'text/plain' : 'application/json'; }
  if (o.keepalive) init.keepalive = true;
  const r = await fetch(API + path, init);
  let data = {};
  try { data = await r.json(); } catch (e) { /* no body */ }
  if (r.status === 401 && data && data.user === null && me) setMe(null, 'expired');
  return { ok: r.ok, status: r.status, data: data || {} };
}

let checking = null;
function check() {
  if (!checking) {
    checking = api('/me').then(r => {
      account.online = true;
      if (r.ok) { account.stats = r.data.stats; setMe(r.data.user, 'check'); }
      return me;
    }).catch(() => { account.online = false; document.dispatchEvent(new CustomEvent('tella:account', { detail: { user: me, reason: 'offline' } })); return me; });
  }
  return checking;
}

async function signIn(mode, f) {
  const body = mode === 'register' ? { name: f.name, email: f.email, password: f.password } : { email: f.email, password: f.password };
  const r = await api(mode === 'register' ? '/auth/register' : '/auth/login', { method: 'POST', body });
  if (!r.ok) throw Object.assign(new Error(r.data.error || 'HTTP ' + r.status), { friendly: r.data.error });
  account.stats = null;
  setMe(r.data.user, mode);
  return me;
}

async function logout() {
  try { await syncRun(push); } catch (e) { /* offline: what isn't up stays on this device */ }
  try { await api('/auth/logout', { method: 'POST' }); } catch (e) { /* the cookie dies with the session anyway */ }
  forgetLocal();
  setMe(null, 'logout');
}

async function rename(name) {
  const r = await api('/me', { method: 'PUT', body: { name } });
  if (!r.ok) throw Object.assign(new Error(r.data.error || 'HTTP ' + r.status), { friendly: r.data.error });
  setMe(r.data.user, 'rename');
  return me;
}

async function removeAccount(password) {
  const r = await api('/me/delete', { method: 'POST', body: { password } });
  if (!r.ok) throw Object.assign(new Error(r.data.error || 'HTTP ' + r.status), { friendly: r.data.error });
  forgetLocal();
  setMe(null, 'deleted');
}

/* The login and sign-up form. Used in the dialog and inline on Min side. */
function authForm(mode, note) {
  const reg = mode === 'register';
  return `<form class="t-auth" novalidate data-mode="${reg ? 'register' : 'login'}">
    <div class="t-auth-head"><span class="t-auth-face">${face({ mini: true, title: 'Tella', animate: false })}</span>
      <div><h2>${reg ? 'Lag en konto' : 'Logg inn'}</h2><p>${note ? esc(note) : reg ? 'Så følger prosjektene og designene dine deg, på mobilen og på PC-en.' : 'Velkommen tilbake til verkstedet.'}</p></div></div>
    <div class="seg t-auth-mode" role="group" aria-label="Logg inn eller lag konto"><button type="button" data-auth="login" aria-pressed="${!reg}">Logg inn</button><button type="button" data-auth="register" aria-pressed="${reg}">Ny konto</button></div>
    ${reg ? '<label class="field"><span>Navn</span><input type="text" name="name" autocomplete="name" maxlength="60" required></label>' : ''}
    <label class="field"><span>E-post</span><input type="email" name="email" autocomplete="email" inputmode="email" maxlength="254" required></label>
    <label class="field"><span>Passord</span><input type="password" name="password" autocomplete="${reg ? 'new-password' : 'current-password'}" minlength="8" maxlength="200" required>${reg ? '<span class="hint">Minst 8 tegn. Tella kan ikke sende deg nytt passord ennå, så velg et du husker, eller la nettleseren huske det.</span>' : ''}</label>
    <p class="t-auth-err" role="alert"></p>
    <button class="btn primary" type="submit">${reg ? 'Lag kontoen' : 'Logg inn'}</button>
    <p class="t-auth-fine">${reg ? 'Tella lagrer navnet, e-postadressen, prosjektene og designene dine. Ingen reklame, ingen deling. Du kan laste ned eller slette alt på Min side.' : 'Har du ikke konto? Velg «Ny konto». Den er gratis.'}</p>
  </form>`;
}
function bindAuth(root, mode, note, done) {
  root.innerHTML = authForm(mode, note);
  const form = $('form', root), err = $('.t-auth-err', form);
  $$('[data-auth]', form).forEach(b => b.addEventListener('click', () => {
    const email = form.email.value;
    bindAuth(root, b.dataset.auth, note, done);
    $('form', root).email.value = email;
    const first = $('form', root).querySelector(b.dataset.auth === 'register' ? '[name="name"]' : '[name="email"]');
    if (first) first.focus();
  }));
  form.addEventListener('submit', async e => {
    e.preventDefault();
    const f = { name: form.name ? form.name.value.trim() : '', email: form.email.value.trim(), password: form.password.value };
    err.textContent = '';
    if (mode === 'register' && !f.name) { err.textContent = 'Skriv navnet ditt.'; form.name.focus(); return; }
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(f.email)) { err.textContent = 'Skriv en gyldig e-postadresse.'; form.email.focus(); return; }
    if (f.password.length < 8) { err.textContent = 'Passordet må ha minst 8 tegn.'; form.password.focus(); return; }
    const btn = $('button[type="submit"]', form); btn.disabled = true;
    try { await signIn(mode, f); if (done) done(me); }
    catch (x) { err.textContent = x.friendly || 'Fikk ikke kontakt med Tella akkurat nå. Prøv igjen om litt.'; }
    finally { btn.disabled = false; }
  });
}
function openLogin(mode, note) {
  let d = $('#t-login');
  if (!d) {
    d = document.createElement('dialog'); d.id = 't-login'; d.className = 't-dialog'; d.setAttribute('aria-label', 'Logg inn');
    d.innerHTML = `<button class="t-dialog-x" type="button" aria-label="Lukk">${icon('x')}</button><div class="t-dialog-body"></div>`;
    document.body.appendChild(d);
    $('.t-dialog-x', d).addEventListener('click', () => d.close());
    d.addEventListener('click', e => { if (e.target === d) d.close(); });     // a click on the backdrop
  }
  bindAuth($('.t-dialog-body', d), mode || 'login', note, () => d.close());
  if (d.showModal) d.showModal(); else d.setAttribute('open', '');
  const first = d.querySelector(mode === 'register' ? '[name="name"]' : '[name="email"]');
  if (first) first.focus();
}

// The header's corner: initials linking to Min side, or «Logg inn».
function drawAccount() {
  const slot = $('.t-acct');
  if (!slot) return;
  const here = document.body.dataset.page === 'profil';
  slot.innerHTML = me
    ? `<a class="t-me" href="profil.html" title="Min side · ${esc(me.name)}" aria-label="Min side, ${esc(me.name)}"${here ? ' aria-current="page"' : ''}>${esc(me.initials || '?')}</a>`
    : '<button class="t-signin" type="button">Logg inn</button>';
  const b = $('.t-signin', slot);
  if (b) b.addEventListener('click', () => openLogin('login'));
}

// ─── Strikkeloggen, synced to the account ───────────────────────────────────────────────────────────
// localStorage stays the working copy (the log works offline and without an account). With an account, every
// project goes up to the service: a project is dirty when it differs from what the service last confirmed,
// pushes are debounced, the page flushes as it closes, and on load and on return to the tab it pulls. Last
// write wins by the project's own `updated`; a project deleted on one device is deleted on the others.

const LOG = 'tella.logg.v1', META = 'tella.sync.v1';
const fnv = s => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193); } return (h >>> 0).toString(36) + '.' + s.length.toString(36); };
// JSON with sorted keys: Postgres (jsonb) hands a project back with its keys reordered, and that is not a change.
const canon = v => Array.isArray(v) ? '[' + v.map(canon).join(',') + ']'
  : v && typeof v === 'object' ? '{' + Object.keys(v).filter(k => v[k] !== undefined).sort().map(k => JSON.stringify(k) + ':' + canon(v[k])).join(',') + '}'
    : JSON.stringify(v === undefined ? null : v);
const sig = p => fnv(canon(p));
const freshMeta = () => ({ uid: null, revs: {}, seen: {}, gone: {} });
let meta = Object.assign(freshMeta(), store.get(META, {}));
const sync = { state: 'local', onMerge: null, timer: null, retry: null, busy: false, again: false, lastPull: 0, linked: 0, started: false };
const saveMeta = () => store.set(META, meta);
const readLog = () => { const l = store.get(LOG, null); return l && Array.isArray(l.projects) ? l : { version: 1, projects: [] }; };
const isDirty = p => meta.seen[p.id] !== sig(p);
const stamp = p => Date.parse(p && p.updated) || 0;
const dirtyCount = () => readLog().projects.filter(isDirty).length + Object.keys(meta.gone).length;

function setSync(state, extra) {
  sync.state = state;
  document.dispatchEvent(new CustomEvent('tella:sync', { detail: Object.assign({ state }, extra || {}) }));
}
function adopt(log) { store.set(LOG, log); saveMeta(); if (sync.onMerge) sync.onMerge(log); }

function linkAccount(u) {
  const log = readLog();
  if (meta.uid && meta.uid !== u.id) {
    // Someone else's account was synced on this device: keep only what never reached it.
    log.projects = log.projects.filter(p => meta.revs[p.id] == null);
    adopt(log);
  }
  meta = freshMeta(); meta.uid = u.id; saveMeta();
  sync.linked = log.projects.length;
}
function forgetLocal() {
  const log = readLog();
  log.projects = log.projects.filter(isDirty);       // what never reached the account stays on this device
  meta = freshMeta();
  adopt(log);
  const d = store.get('tella.design.ai', null);
  if (d && d.saved) store.del('tella.design.ai');
}

async function pull() {
  const r = await api('/projects');
  if (r.status === 401) return;
  if (!r.ok) throw new Error('pull ' + r.status);
  sync.lastPull = Date.now();
  const log = readLog(), byId = {}, there = new Set();
  log.projects.forEach(p => { byId[p.id] = p; });
  let changed = false, added = false;
  r.data.projects.forEach(s => {
    there.add(s.id);
    const l = byId[s.id];
    if (s.deleted) {
      if (l) { log.projects = log.projects.filter(p => p.id !== s.id); changed = true; }
      delete meta.revs[s.id]; delete meta.seen[s.id]; delete meta.gone[s.id];
      return;
    }
    if (meta.gone[s.id] || meta.revs[s.id] === s.rev) return;      // deleted here and on its way, or nothing new there
    if (!l) { log.projects.push(s.data); added = changed = true; }
    else if (sig(l) === sig(s.data)) { /* the same project: only the revision is news */ }
    else if (!isDirty(l) || stamp(s.data) > stamp(l)) { log.projects[log.projects.indexOf(l)] = s.data; changed = true; }
    else { meta.revs[s.id] = s.rev; return; }                         // ours is newer: it goes up next, over theirs
    meta.revs[s.id] = s.rev; meta.seen[s.id] = sig(s.data);
  });
  // Known to the account once but gone from it (an account restored from a backup): send it again.
  log.projects.forEach(p => { if (!there.has(p.id) && meta.revs[p.id] != null) { delete meta.revs[p.id]; delete meta.seen[p.id]; } });
  if (added) log.projects.sort((a, b) => (Date.parse(b.created) || 0) - (Date.parse(a.created) || 0));
  if (changed) adopt(log); else saveMeta();
}

async function push() {
  if (sync.busy) { sync.again = true; return; }
  sync.busy = true;
  try {
    for (const id of Object.keys(meta.gone)) {
      const r = await api('/projects/' + id, { method: 'DELETE' });
      if (r.status === 401) return;
      if (r.ok || r.status === 400 || r.status === 404) { delete meta.gone[id]; saveMeta(); } else throw new Error('delete ' + r.status);
    }
    for (const p of readLog().projects.filter(isDirty)) {
      const sent = sig(p), body = { data: p, base_rev: meta.revs[p.id] == null ? null : meta.revs[p.id] };
      let r = await api('/projects/' + p.id, { method: 'PUT', body });
      if (r.status === 409 && r.data.server) {
        const s = r.data.server;
        if (s.data && (sig(s.data) === sent || stamp(s.data) > stamp(p))) {      // theirs is the same, or newer: keep theirs
          const log = readLog(); log.projects = log.projects.map(q => q.id === p.id ? s.data : q); meta.revs[p.id] = s.rev; meta.seen[p.id] = sig(s.data); adopt(log); continue;
        }
        r = await api('/projects/' + p.id, { method: 'PUT', body: Object.assign(body, { force: true }) });
      }
      if (r.status === 401) return;
      if (r.ok) { meta.revs[p.id] = r.data.rev; meta.seen[p.id] = sent; saveMeta(); }
      else if (r.status === 410) { const log = readLog(); log.projects = log.projects.filter(q => q.id !== p.id); delete meta.revs[p.id]; delete meta.seen[p.id]; adopt(log); }
      else if (r.status === 400 || r.status === 413) { meta.seen[p.id] = sent; saveMeta(); }   // the service won't take it; it stays here
      else throw new Error('push ' + r.status);
    }
  } finally { sync.busy = false; }
  if (sync.again) { sync.again = false; await push(); }
}

async function syncRun(fn) {
  if (!me) { setSync('local'); return; }
  if (navigator.onLine === false) { setSync('offline'); return; }
  clearTimeout(sync.retry);
  setSync('saving');
  try {
    await fn();
    if (!me) { setSync('local'); return; }
    const n = sync.linked; sync.linked = 0;
    setSync(dirtyCount() ? 'pending' : 'saved', n ? { linked: n } : null);
  } catch (e) {
    setSync(navigator.onLine === false ? 'offline' : 'error');
    sync.retry = setTimeout(() => syncRun(push), 30000);
  }
}
const both = async () => { await pull(); await push(); };

// The page is closing: send what's dirty without waiting for an answer (keepalive, a POST the service accepts
// without a preflight). What doesn't make it goes up at the next visit.
function flushNow() {
  if (!me) return;
  readLog().projects.filter(isDirty).forEach(p => {
    const body = JSON.stringify({ data: p, base_rev: meta.revs[p.id] == null ? null : meta.revs[p.id] });
    if (body.length > 60000) return;
    try { fetch(API + '/projects/' + p.id, { method: 'POST', credentials: 'include', keepalive: true, headers: { 'Content-Type': 'text/plain' }, body }).catch(() => {}); } catch (e) { /* over the keepalive quota */ }
  });
}

/* Start syncing the log on this page. onMerge(log) runs when the account changed the local copy. */
function startSync(onMerge) {
  sync.onMerge = onMerge;
  if (sync.started) return;
  sync.started = true;
  document.addEventListener('tella:account', e => {
    const u = e.detail.user;
    if (e.detail.reason === 'offline') { setSync(u ? 'offline' : 'local'); return; }
    if (!u) { setSync('local'); return; }
    if (meta.uid !== u.id) linkAccount(u);
    syncRun(both);
  });
  document.addEventListener('visibilitychange', () => {
    if (!me) return;
    if (document.visibilityState === 'hidden') syncRun(push);
    else if (Date.now() - sync.lastPull > 15000) syncRun(both);
  });
  window.addEventListener('pagehide', flushNow);
  window.addEventListener('online', () => { if (me) syncRun(both); });
  setSync(me ? 'saving' : 'local');
  check();
}
const syncApi = {
  start: startSync,
  touch() { if (!me) return; clearTimeout(sync.timer); setSync('pending'); sync.timer = setTimeout(() => syncRun(push), 1500); },
  removed(id) { if (!me) return; delete meta.seen[id]; if (meta.revs[id] != null) { meta.gone[id] = 1; delete meta.revs[id]; } saveMeta(); syncRun(push); },
  flush: () => syncRun(push),
  pull: () => syncRun(both),
  get state() { return sync.state; },
  isDirty,
};
Object.assign(account, { api, check, signIn, logout, rename, remove: removeAccount, open: openLogin, form: bindAuth, API });

// 'claude-opus-5-5' → 'Claude Opus 5.5' (what the service stores) ; anything else as it is.
const modelName = m => !m ? 'Tella' : String(m).replace(/^claude-([a-z]+)-(\d+)-(\d+).*$/, (x, f, a, b) => `Claude ${f[0].toUpperCase()}${f.slice(1)} ${a}.${b}`);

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
      <div class="t-tools"><span class="t-acct"></span><button class="t-theme" type="button" aria-label="Bytt mellom dag og kveld" title="Dag / kveld"></button></div>
    </div></header>`;
    drawAccount();
    check();           // the remembered login is confirmed (or a session found) by the service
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
          <div><h4>Verkstedet</h4><ul><li><a href="design.html">Mønsterverkstedet</a></li><li><a href="regn.html">Regnestua</a></li><li><a href="logg.html">Strikkeloggen</a></li><li><a href="profil.html">Min side</a></li></ul></div>
          <div><h4>Om Tella</h4><ul><li><a href="index.html#historien">Historien</a></li><li><a href="index.html#veien">Veien videre</a></li><li><a href="modellprove.html">Modellprøven</a></li><li><a href="designsprak.html">Designspråket</a></li></ul></div>
        </div>
        <p class="fine">Ikke offentlig lansert. Oppskriftene er prototyper, og regnemotoren gjør foreløpig raglangensere, luer, votter og sokker. Uten konto blir det du lagrer i denne nettleseren; med konto lagres prosjektene og designene dine hos Tella.</p>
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

window.Tella = { face, ball, knitSVG, chartSVG, svgUrl, band, paintBands, MOTIFS, BANDS, PALETTES, shade, icon, $, $$, esc, rich, store, isDark, chrome, colors: C,
  API, account, sync: syncApi, modelName };
document.addEventListener('DOMContentLoaded', chrome);
})();

// ── traffic: one cookieless count per page view, and the seconds the page was visible (slensvik.com/traffic.html;
//    ENEXT sql/traffic.sql). Nothing is kept in the browser except an opt-out: ?notrack=1 (undo with ?notrack=0). ──
(() => {
  try {
    if (!/(^|\.)slensvik\.com$/.test(location.hostname) || navigator.webdriver) return;
    try {
      if (/[?&]notrack=1\b/.test(location.search)) localStorage.setItem('slensvik.notrack', '1');
      if (/[?&]notrack=0\b/.test(location.search)) localStorage.removeItem('slensvik.notrack');
      if (localStorage.getItem('slensvik.notrack') === '1') return;
    } catch (e) { /* storage blocked: count as usual */ }
    const HIT = 'https://api.slensvik.com/rpc/hit', p = location.pathname;
    let ref = '';
    try { const r = document.referrer ? new URL(document.referrer) : null; if (r && r.hostname !== location.hostname) ref = r.hostname; } catch (e) { /* no referrer */ }
    // text/plain keeps it a CORS "simple" request: no preflight, and keepalive survives the page closing
    const send = (o, keep) => { try { fetch(HIT, { method: 'POST', body: JSON.stringify(o), headers: { 'Content-Type': 'text/plain' }, keepalive: !!keep, credentials: 'omit' }).catch(() => {}); } catch (e) { /* ignore */ } };
    const view = () => setTimeout(() => send({ p, r: ref, w: Math.round(screen.width || innerWidth), k: 'view' }), 300);
    if (document.readyState === 'complete') view(); else addEventListener('load', view, { once: true });
    // visible time, reported each time the page is hidden (tab switch, close) as the seconds since the last report
    let since = document.visibilityState === 'visible' ? Date.now() : 0, acc = 0;
    const flush = () => {
      if (since) { acc += Date.now() - since; since = 0; }
      const s = Math.round(acc / 1000);
      if (s >= 2) { send({ p, k: 'time', s }, true); acc = 0; }
    };
    document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'hidden') flush(); else since = Date.now(); });
    addEventListener('pagehide', flush);
  } catch (e) { /* counting must never break a page */ }
})();
