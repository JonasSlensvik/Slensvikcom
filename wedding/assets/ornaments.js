/* Drawn ornaments for the wedding page (2026-12-16): tree peonies (Luoyang's flower), the ink-wash hills of Longmen,
   the moon gate's ring, the venue by its lake, a water-banquet table. Everything is generated SVG with a seeded
   random, so a reload draws the same flowers. window.Orn */
window.Orn = (function () {
  'use strict';
  const TAU = Math.PI * 2;
  let gid = 0;

  function rng(seed) {                       // mulberry32
    let a = seed >>> 0;
    return function () {
      a |= 0; a = a + 0x6D2B79F5 | 0;
      let t = Math.imul(a ^ a >>> 15, 1 | a);
      t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
      return ((t ^ t >>> 14) >>> 0) / 4294967296;
    };
  }
  const f1 = (v) => (Math.round(v * 10) / 10).toString();
  const pt = (r, a) => [r * Math.cos(a), r * Math.sin(a)];

  const PEONY = {
    pink:  { base: '#B93A63', mid: '#E07895', edge: '#FBD8E1', line: '#9C2C52', heart: '#F4C24F' },
    white: { base: '#E6A9B9', mid: '#F8E6EA', edge: '#FFFFFF', line: '#C98A9C', heart: '#F2C14E' },
    red:   { base: '#7E1626', mid: '#BE3246', edge: '#F08C92', line: '#6A1220', heart: '#F5C553' },
    coral: { base: '#C9543F', mid: '#EE9278', edge: '#FCDCCD', line: '#A9402F', heart: '#F4C24F' },
  };

  // one petal: from the centre out to a ruffled edge between angles a − w and a + w
  function petal(R, a, w, rand, cup) {
    const n = 3 + Math.floor(rand() * 3);
    const [x0, y0] = pt(R * 0.82, a - w);
    let d = `M0,0Q${f1(pt(R * 0.5, a - w * 1.25)[0])},${f1(pt(R * 0.5, a - w * 1.25)[1])} ${f1(x0)},${f1(y0)}`;
    for (let i = 0; i < n; i++) {
      const p0 = a - w + (2 * w) * (i + 0.5) / n, p1 = a - w + (2 * w) * (i + 1) / n;
      const rOut = R * (1.02 + 0.08 * rand()) * (cup ? 0.94 : 1), rEnd = R * (0.86 + 0.1 * rand());
      const [cx, cy] = pt(rOut * 1.08, p0), [ex, ey] = pt(i === n - 1 ? R * 0.82 : rEnd, p1);
      d += `Q${f1(cx)},${f1(cy)} ${f1(ex)},${f1(ey)}`;
    }
    const [c2x, c2y] = pt(R * 0.5, a + w * 1.25);
    d += `Q${f1(c2x)},${f1(c2y)} 0,0Z`;
    return d;
  }

  // a tree peony seen from above-front: four rings of ruffled petals and a gold heart
  function peony(opt) {
    const o = Object.assign({ r: 100, color: 'pink', seed: 7, x: 0, y: 0, tilt: 0.86, rot: 0 }, opt || {});
    const c = PEONY[o.color] || PEONY.pink, rand = rng(o.seed), id = 'pg' + (++gid);
    const R = o.r;
    let s = `<defs><radialGradient id="${id}" gradientUnits="userSpaceOnUse" cx="0" cy="0" r="${f1(R * 1.08)}">` +
            `<stop offset="0" stop-color="${c.base}"/><stop offset=".42" stop-color="${c.mid}"/><stop offset="1" stop-color="${c.edge}"/></radialGradient>` +
            `<radialGradient id="${id}i" gradientUnits="userSpaceOnUse" cx="0" cy="0" r="${f1(R * 0.62)}">` +
            `<stop offset="0" stop-color="${c.base}"/><stop offset=".6" stop-color="${c.mid}"/><stop offset="1" stop-color="${c.edge}"/></radialGradient></defs>`;
    s += `<g transform="translate(${f1(o.x)},${f1(o.y)}) rotate(${f1(o.rot)}) scale(1,${o.tilt})">`;
    const rings = [[10, 1, 0.42], [9, 0.8, 0.44], [7, 0.6, 0.5], [6, 0.42, 0.56]];
    rings.forEach(([n, k, w], ri) => {
      const off = rand() * TAU;
      for (let i = 0; i < n; i++) {
        const a = off + i * TAU / n + (rand() - 0.5) * 0.25;
        const pr = R * k * (0.9 + rand() * 0.18);
        s += `<path d="${petal(pr, a, w * (0.9 + rand() * 0.25), rand, ri > 1)}" fill="url(#${ri > 1 ? id + 'i' : id})" stroke="${c.line}" stroke-opacity=".28" stroke-width="${f1(R * 0.008)}"/>`;
        if (ri < 2) {                       // two faint veins
          for (const dv of [-0.18, 0.16]) {
            const [vx, vy] = pt(pr * 0.78, a + dv * w);
            s += `<path d="M0,0Q${f1(pt(pr * 0.4, a + dv * w * 0.6)[0])},${f1(pt(pr * 0.4, a + dv * w * 0.6)[1])} ${f1(vx)},${f1(vy)}" fill="none" stroke="${c.line}" stroke-opacity=".16" stroke-width="${f1(R * 0.006)}"/>`;
          }
        }
      }
    });
    // stamens: a ring of gold filaments and dots around a green-gold centre
    let st = '';
    for (let i = 0; i < 26; i++) {
      const a = i * TAU / 26 + rand() * 0.2, r1 = R * (0.11 + rand() * 0.05);
      const [x, y] = pt(r1, a);
      st += `<circle cx="${f1(x)}" cy="${f1(y)}" r="${f1(R * (0.022 + rand() * 0.014))}" fill="${c.heart}"/>`;
    }
    s += `<circle r="${f1(R * 0.11)}" fill="#C9A23B" opacity=".55"/>` + st +
         `<circle r="${f1(R * 0.05)}" fill="#9DB46A"/><circle r="${f1(R * 0.025)}" fill="#C9D98F"/>`;
    s += '</g>';
    return s;
  }

  function leaf(x, y, len, ang, col, rand) {
    // a peony leaf: three pointed leaflets on a short stalk
    let s = '';
    const lobes = [[-0.55, 0.78], [0, 1], [0.6, 0.82]];
    for (const [da, k] of lobes) {
      const a = ang + da + (rand() - 0.5) * 0.15, l = len * k;
      const [tx, ty] = [x + Math.cos(a) * l, y + Math.sin(a) * l];
      const w = l * 0.26, nx = -Math.sin(a) * w, ny = Math.cos(a) * w;
      const mx = x + Math.cos(a) * l * 0.45, my = y + Math.sin(a) * l * 0.45;
      s += `<path d="M${f1(x)},${f1(y)}Q${f1(mx + nx)},${f1(my + ny)} ${f1(tx)},${f1(ty)}Q${f1(mx - nx)},${f1(my - ny)} ${f1(x)},${f1(y)}Z" fill="${col}"/>`;
      s += `<path d="M${f1(x)},${f1(y)}L${f1(x + Math.cos(a) * l * 0.85)},${f1(y + Math.sin(a) * l * 0.85)}" stroke="#0E3B2B" stroke-opacity=".35" stroke-width="1"/>`;
    }
    return s;
  }

  function bud(x, y, r, col, rot) {
    const c = PEONY[col] || PEONY.pink;
    return `<g transform="translate(${f1(x)},${f1(y)}) rotate(${f1(rot)})">` +
      `<path d="M0,${f1(r)}C${f1(-r * 1.05)},${f1(r * 0.4)} ${f1(-r * 0.7)},${f1(-r)} 0,${f1(-r * 1.15)}C${f1(r * 0.7)},${f1(-r)} ${f1(r * 1.05)},${f1(r * 0.4)} 0,${f1(r)}Z" fill="${c.mid}"/>` +
      `<path d="M0,${f1(r)}C${f1(-r * 0.6)},${f1(r * 0.2)} ${f1(-r * 0.3)},${f1(-r * 0.7)} 0,${f1(-r * 0.95)}" fill="none" stroke="${c.line}" stroke-opacity=".4"/>` +
      `<path d="M${f1(-r * 0.95)},${f1(r * 0.55)}Q0,${f1(r * 1.4)} ${f1(r * 0.95)},${f1(r * 0.55)}Q0,${f1(r * 0.9)} ${f1(-r * 0.95)},${f1(r * 0.55)}Z" fill="#5E8F62"/></g>`;
  }

  // a branch of peonies for a corner: stems, leaves, two flowers and a bud (viewBox 0 0 400 400)
  function branch(opt) {
    const o = Object.assign({ seed: 3, colors: ['pink', 'white'], fit: 'xMidYMid meet', view: '0 0 400 400' }, opt || {});
    const rand = rng(o.seed);
    const green = ['#5E8F62', '#4E7E57', '#6FA06E'];
    let s = `<svg viewBox="${o.view}" preserveAspectRatio="${o.fit}" xmlns="http://www.w3.org/2000/svg">`;
    s += `<path d="M20,400C80,330 120,260 190,215M110,300C150,250 210,200 290,160M150,262C150,220 130,170 110,120" fill="none" stroke="#4A3A2C" stroke-width="5" stroke-linecap="round" opacity=".85"/>`;
    const leaves = [[60, 352, 70, -1.2], [100, 310, 64, -0.1], [140, 272, 58, -1.9], [205, 214, 54, 0.3], [250, 180, 50, -1.4], [128, 160, 46, -2.6], [80, 380, 60, 0.2]];
    for (const [x, y, l, a] of leaves) s += leaf(x, y, l, a, green[Math.floor(rand() * 3)], rand);
    s += `<g>${peony({ x: 230, y: 175, r: 96, color: o.colors[0], seed: o.seed * 11 + 1, rot: -14 })}</g>`;
    s += `<g>${peony({ x: 116, y: 104, r: 62, color: o.colors[1] || o.colors[0], seed: o.seed * 13 + 5, rot: 22, tilt: 0.8 })}</g>`;
    s += bud(300, 150, 16, o.colors[0], 48) + bud(150, 250, 12, o.colors[1] || 'pink', -30);
    return s + '</svg>';
  }

  // ── the ink-wash hills of Longmen for the hero: ridges fading into mist, the river, a pavilion, swallows ──
  function ridge(rand, w, base, amp, rough, step) {
    const pts = [];
    let y = base, v = 0;
    for (let x = -20; x <= w + 20; x += step) {
      v += (rand() - 0.5) * rough; v *= 0.86;
      y += v; y += (base - y) * 0.04;
      pts.push([x, y - amp * Math.pow(Math.sin(x / w * Math.PI * (1.3 + rand() * 0.02) + 0.4), 2)]);
    }
    return pts;
  }
  function hero(svg) {
    const W = 1600, H = 900, rand = rng(18042028);
    const css = getComputedStyle(document.documentElement);
    const v = (n) => css.getPropertyValue(n).trim();
    const layers = [
      { base: 560, amp: 170, rough: 26, col: v('--mount-1'), op: 0.55 },
      { base: 640, amp: 150, rough: 30, col: v('--mount-2'), op: 0.6 },
      { base: 720, amp: 120, rough: 34, col: v('--mount-3'), op: 0.55 },
    ];
    const mist = v('--mist');
    let s = '<defs>';
    layers.forEach((L, i) => {
      s += `<linearGradient id="hm${i}" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${L.col}" stop-opacity="${L.op}"/>` +
           `<stop offset=".55" stop-color="${L.col}" stop-opacity="${L.op * 0.5}"/><stop offset="1" stop-color="${mist}" stop-opacity="0"/></linearGradient>`;
    });
    s += `<radialGradient id="hsun"><stop offset="0" stop-color="#E8504A"/><stop offset=".7" stop-color="#C9302F"/><stop offset="1" stop-color="#C9302F" stop-opacity="0"/></radialGradient>`;
    s += `<linearGradient id="hriver" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="${v('--river')}" stop-opacity="0"/><stop offset=".5" stop-color="${v('--river')}"/><stop offset="1" stop-color="${v('--river')}" stop-opacity="0"/></linearGradient>`;
    s += '</defs>';
    s += `<circle cx="1210" cy="250" r="86" fill="url(#hsun)" opacity=".82"/>`;
    layers.forEach((L, i) => {
      const pts = ridge(rand, W, L.base, L.amp, L.rough, 16);
      // the gorge: hills part in the middle where the Yi runs through
      const d = pts.map(([x, y], k) => {
        const gap = Math.exp(-Math.pow((x - 800) / (150 + i * 40), 2)) * (60 + i * 30);
        return (k ? 'L' : 'M') + f1(x) + ',' + f1(y + gap);
      }).join('') + `L${W + 20},${H}L-20,${H}Z`;
      s += `<path d="${d}" fill="url(#hm${i})"/>`;
      if (i === 0) {                         // the pavilion on the east hill (Xiangshan Temple)
        const px = 1010, py = pts.find(p => p[0] >= px)[1] + 6;
        s += `<g transform="translate(${px},${f1(py)})" fill="${v('--mount-3')}" opacity=".7">` +
             `<rect x="-14" y="-30" width="28" height="30"/><path d="M-34,-28Q0,-44 34,-28L22,-36Q0,-50 -22,-36Z"/>` +
             `<rect x="-9" y="-54" width="18" height="16"/><path d="M-24,-50Q0,-64 24,-50L14,-58Q0,-70 -14,-58Z"/><rect x="-1.5" y="-78" width="3" height="12"/></g>`;
      }
    });
    s += `<path d="M380,${H}C620,800 700,780 800,770C900,780 980,800 1220,${H}Z" fill="url(#hriver)" opacity=".9"/>`;
    for (let k = 0; k < 7; k++) {
      const y = 800 + k * 14, w2 = 120 - k * 9;
      s += `<path d="M${800 - w2},${y}h${w2 * 0.8}M${800 + w2 * 0.3},${y + 5}h${w2 * 0.7}" stroke="${v('--ink-3')}" stroke-opacity=".18" stroke-width="1.2" stroke-linecap="round"/>`;
    }
    // two swallows, flying together
    const swallow = (x, y, sc, r) => `<path transform="translate(${x},${y}) rotate(${r}) scale(${sc})" d="M0,0C-8,-6 -18,-6 -30,-2C-18,-3 -10,0 -4,4C-10,8 -14,16 -16,22C-8,14 -2,8 2,4C10,2 22,4 34,0C22,-2 10,-2 0,0Z" fill="${v('--ink')}" opacity=".6"/>`;
    s += swallow(1040, 360, 1.1, -8) + swallow(1110, 396, 0.85, 6);
    // melt the bottom into the page
    s += `<defs><linearGradient id="hfade" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${v('--paper')}" stop-opacity="0"/><stop offset="1" stop-color="${v('--paper')}"/></linearGradient></defs><rect x="-20" y="700" width="${W + 40}" height="201" fill="url(#hfade)"/>`;
    svg.innerHTML = s;
  }

  // ── the moon gate's ring: it draws itself on load (CSS), and a glint of light travels round the gold ──
  function ring(svg) {
    let s = `<defs><radialGradient id="rg-disc"><stop offset="0" stop-color="#3A050A" stop-opacity=".18"/><stop offset=".8" stop-color="#3A050A" stop-opacity=".36"/><stop offset="1" stop-color="#2A0306" stop-opacity=".5"/></radialGradient>` +
            `<linearGradient id="rg-gold" x1="0" y1="-1" x2="0" y2="1" gradientUnits="objectBoundingBox"><stop offset="0" stop-color="#FFE7AE"/><stop offset=".5" stop-color="#D9A24B"/><stop offset="1" stop-color="#F1CB7E"/></linearGradient>` +
            `<linearGradient id="rg-glint" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#FFF6DA" stop-opacity="0"/><stop offset=".5" stop-color="#FFF8E6"/><stop offset="1" stop-color="#FFF6DA" stop-opacity="0"/></linearGradient>` +
            `<filter id="rg-blur" x="-20%" y="-20%" width="140%" height="140%"><feGaussianBlur stdDeviation="2.2"/></filter></defs>`;
    s += `<circle class="ring-halo" r="300" fill="none" stroke="#E7C37A" stroke-opacity=".18" stroke-width="10"/>`;
    s += `<circle class="ring-disc" r="282" fill="url(#rg-disc)"/>`;
    s += `<circle class="ring-draw ring-main" r="290" fill="none" stroke="url(#rg-gold)" stroke-width="3" pathLength="1000" transform="rotate(-90)"/>`;
    s += `<circle class="ring-draw ring-inner" r="270" fill="none" stroke="#E7C37A" stroke-opacity=".75" stroke-width="1.2" pathLength="1000" transform="rotate(90)"/>`;
    let lat = '';
    for (let k = 0; k < 72; k++) {         // the band: a lattice of diamonds and dots (a nod to window lattices)
      const a = k * TAU / 72;
      const [x, y] = pt(280, a);
      lat += `<rect x="-4" y="-4" width="8" height="8" transform="translate(${f1(x)},${f1(y)}) rotate(${f1(a * 180 / Math.PI + 45)})" fill="none" stroke="#E7C37A" stroke-opacity=".8" stroke-width="1"/>`;
      const [x2, y2] = pt(280, a + TAU / 144);
      lat += `<circle cx="${f1(x2)}" cy="${f1(y2)}" r="1.3" fill="#E7C37A" fill-opacity=".8"/>`;
    }
    s += `<g class="ring-lattice">${lat}</g>`;
    s += `<circle class="ring-dots" r="246" fill="none" stroke="#E7C37A" stroke-opacity=".22" stroke-width="1" stroke-dasharray="2 6"/>`;
    s += `<g class="ring-glint"><circle r="290" fill="none" stroke="url(#rg-glint)" stroke-width="6" stroke-linecap="round" pathLength="1000" stroke-dasharray="70 930" filter="url(#rg-blur)"/>` +
         `<circle r="290" fill="none" stroke="#FFF8E6" stroke-width="1.6" stroke-linecap="round" pathLength="1000" stroke-dasharray="40 960" stroke-dashoffset="-15"/></g>`;
    svg.innerHTML = s;
  }

  // ── the venue by its lake, after the hotel's garden ──
  function venue(svg) {
    const css = getComputedStyle(document.documentElement), v = (n) => css.getPropertyValue(n).trim();
    const dark = document.documentElement.getAttribute('data-theme') === 'dark';
    const sky0 = dark ? '#2A1C1A' : '#F7EBDD', sky1 = dark ? '#3B2622' : '#EBD9C2';
    const roof = dark ? '#4B4F57' : '#4A4F57', roofHi = dark ? '#646A74' : '#646B75', wall = dark ? '#B9A894' : '#EADFCB', win = dark ? '#3A2F2A' : '#6B5E52';
    const hill1 = dark ? '#3B3330' : '#B9C4A9', hill2 = dark ? '#2E2826' : '#94A98C', water = dark ? '#28323A' : '#BFD3D0';
    let s = `<defs><linearGradient id="vs" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${sky0}"/><stop offset="1" stop-color="${sky1}"/></linearGradient>` +
            `<linearGradient id="vw" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${water}"/><stop offset="1" stop-color="${dark ? '#1E262C' : '#A9C3C0'}"/></linearGradient>` +
            `<clipPath id="vc"><rect width="640" height="400" rx="18"/></clipPath></defs><g clip-path="url(#vc)">`;
    s += `<rect width="640" height="400" fill="url(#vs)"/>`;
    s += `<circle cx="505" cy="92" r="34" fill="${v('--red')}" opacity=".75"/>`;
    s += `<path d="M0,190C80,140 140,120 220,150C290,175 330,110 420,120C500,130 560,100 640,130V260H0Z" fill="${hill1}" opacity=".85"/>`;
    s += `<path d="M0,215C90,190 160,200 230,190C320,176 380,200 460,186C540,174 600,190 640,180V260H0Z" fill="${hill2}" opacity=".9"/>`;
    // the hotel: two long wings and a centre hall under low hip roofs
    const wing = (x, y, w, h, floors) => {
      let g = `<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="${wall}"/>`;
      for (let f = 0; f < floors; f++) g += `<rect x="${x + 6}" y="${y + 8 + f * (h - 12) / floors}" width="${w - 12}" height="${(h - 12) / floors - 7}" fill="${win}" opacity=".55"/>`;
      for (let k = x + 18; k < x + w - 10; k += 22) g += `<rect x="${k}" y="${y + 6}" width="2" height="${h - 8}" fill="${wall}" opacity=".9"/>`;
      g += `<path d="M${x - 16},${y + 2}L${x + 10},${y - 18}H${x + w - 10}L${x + w + 16},${y + 2}Z" fill="${roof}"/>`;
      g += `<path d="M${x - 16},${y + 2}L${x + 10},${y - 18}H${x + w - 10}L${x + w + 16},${y + 2}" fill="none" stroke="${roofHi}" stroke-width="2"/>`;
      return g;
    };
    s += wing(70, 214, 170, 40, 2) + wing(400, 214, 170, 40, 2);
    s += `<rect x="250" y="196" width="140" height="58" fill="${wall}"/><rect x="262" y="206" width="116" height="40" fill="${win}" opacity=".45"/>`;
    for (let k = 270; k < 380; k += 16) s += `<rect x="${k}" y="204" width="3" height="50" fill="${wall}"/>`;
    s += `<path d="M228,200L262,172H378L412,200Z" fill="${roof}"/><path d="M250,176L278,154H362L390,176Z" fill="${roof}"/>`;
    s += `<path d="M228,200L262,172H378L412,200M250,176L278,154H362L390,176" fill="none" stroke="${roofHi}" stroke-width="2"/>`;
    s += `<path d="M226,201q-6,-1 -10,-6M414,201q6,-1 10,-6M248,177q-6,-1 -9,-6M392,177q6,-1 9,-6" fill="none" stroke="${roof}" stroke-width="3" stroke-linecap="round"/>`;
    // the lake, with the hall reflected
    s += `<rect y="262" width="640" height="138" fill="url(#vw)"/>`;
    s += `<g opacity=".22" transform="translate(0,524) scale(1,-1)"><rect x="250" y="196" width="140" height="58" fill="${wall}"/><path d="M228,200L262,172H378L412,200Z" fill="${roof}"/><rect x="70" y="214" width="170" height="40" fill="${wall}"/><rect x="400" y="214" width="170" height="40" fill="${wall}"/></g>`;
    for (let k = 0; k < 9; k++) s += `<path d="M${40 + k * 68},${290 + (k % 3) * 22}h${30 + (k % 4) * 8}" stroke="${dark ? '#55636B' : '#F4F8F6'}" stroke-width="1.6" stroke-linecap="round" opacity=".7"/>`;
    s += `<rect y="256" width="640" height="8" fill="${dark ? '#3D342E' : '#D8CDB8'}"/>`;
    // a pavilion on the water
    s += `<g transform="translate(560,300)"><rect x="-26" y="-6" width="52" height="5" fill="${wall}"/><rect x="-20" y="-34" width="3" height="28" fill="${roof}"/><rect x="17" y="-34" width="3" height="28" fill="${roof}"/>` +
         `<path d="M-38,-32Q0,-52 38,-32L26,-42Q0,-58 -26,-42Z" fill="${roof}"/><rect x="-1.5" y="-62" width="3" height="10" fill="${roof}"/><path d="M-26,0h52" stroke="${roof}" stroke-width="1" opacity=".6"/></g>`;
    // willows
    const willow = (x, y, h) => {
      let g = `<path d="M${x},${y}C${x - 4},${y - h * 0.5} ${x + 6},${y - h * 0.8} ${x},${y - h}" fill="none" stroke="#5B4A3A" stroke-width="5" stroke-linecap="round"/>`;
      for (let k = 0; k < 14; k++) {
        const a = -1.2 + k * 0.18, sx = x + Math.cos(a) * 14, sy = y - h + Math.sin(a) * 8;
        g += `<path d="M${f1(sx)},${f1(sy)}c${f1(Math.cos(a) * 18)},10 ${f1(Math.cos(a) * 24)},${f1(h * 0.45)} ${f1(Math.cos(a) * 20)},${f1(h * 0.7)}" fill="none" stroke="${dark ? '#5E8A6A' : '#7FA36E'}" stroke-width="2.2" stroke-linecap="round" opacity=".85"/>`;
      }
      return g;
    };
    s += willow(38, 300, 120) + willow(610, 236, 90);
    // peonies along the near shore
    s += `<g transform="translate(150,360) scale(.42)">${peony({ r: 70, color: 'pink', seed: 31 })}</g>`;
    s += `<g transform="translate(205,378) scale(.32)">${peony({ r: 70, color: 'white', seed: 37 })}</g>`;
    s += `<g transform="translate(470,372) scale(.38)">${peony({ r: 70, color: 'red', seed: 41 })}</g>`;
    s += `</g>`;
    svg.innerHTML = s;
  }

  // ── a round banquet table seen from above (the Water Banquet card) ──
  function banquet() {
    const rand = rng(24);
    const soups = ['#C9792F', '#E0B24C', '#9A3B2C', '#E8D7A6', '#7A9A5C', '#B8572F', '#D9A36A', '#F0E2C0'];
    let s = `<svg viewBox="0 0 400 250" xmlns="http://www.w3.org/2000/svg"><g transform="translate(200,125)">`;
    s += `<ellipse rx="150" ry="104" fill="#8E1B22"/><ellipse rx="146" ry="100" fill="none" stroke="#E7C37A" stroke-width="2"/>`;
    s += `<ellipse rx="78" ry="54" fill="#6E1219" stroke="#E7C37A" stroke-opacity=".6"/>`;
    for (let k = 0; k < 10; k++) {                 // place settings
      const a = k * TAU / 10;
      s += `<ellipse cx="${f1(Math.cos(a) * 124)}" cy="${f1(Math.sin(a) * 84)}" rx="13" ry="9" fill="#FBF3E4"/><ellipse cx="${f1(Math.cos(a) * 124)}" cy="${f1(Math.sin(a) * 84)}" rx="8" ry="5.5" fill="none" stroke="#4E6E9A" stroke-opacity=".5"/>`;
    }
    for (let k = 0; k < 9; k++) {                  // bowls on the lazy Susan
      const a = k * TAU / 9 + 0.2, r = k === 8 ? 0 : 1;
      const x = Math.cos(a) * 50 * r, y = Math.sin(a) * 34 * r;
      s += `<ellipse cx="${f1(x)}" cy="${f1(y)}" rx="16" ry="11.5" fill="#FBF3E4" stroke="#4E6E9A" stroke-width="1.5"/>` +
           `<ellipse cx="${f1(x)}" cy="${f1(y)}" rx="12" ry="8.5" fill="${soups[k % soups.length]}"/>` +
           `<path d="M${f1(x - 6)},${f1(y - 14)}q3,-6 0,-12M${f1(x + 3)},${f1(y - 15)}q3,-6 0,-12" fill="none" stroke="#fff" stroke-opacity="${0.35 + rand() * 0.3}" stroke-linecap="round"/>`;
    }
    return s + '</g></svg>';
  }

  return { peony, branch, hero, ring, venue, banquet, rng };
})();
