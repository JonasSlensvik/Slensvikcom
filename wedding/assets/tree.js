/* The wishing tree (2026-12-16): an ink-brush tree in blossom; every public message hangs from a branch as a red
   tag (福 a wish, 笑 a joke, 心 from the heart, 智 advice) that sways and opens on a tap. Sealed messages are a
   little stack of red envelopes at the foot of the tree. window.WishTree */
window.WishTree = (function () {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const W = 600, H = 540;
  const GLYPH = { wish: '福', joke: '笑', heart: '心', advice: '智' };
  let svg, spots = [], tagLayer, onOpen;

  const el = (tag, attrs, parent) => {
    const n = document.createElementNS(NS, tag);
    for (const k in attrs || {}) n.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(n);
    return n;
  };

  function grow(rand) {
    const shapes = [], tips = [], blossoms = [];
    function branch(x, y, ang, len, w, depth) {
      const bend = (rand() - 0.5) * 0.5;
      const x2 = x + Math.cos(ang) * len, y2 = y + Math.sin(ang) * len;
      const cx = x + Math.cos(ang + bend) * len * 0.55, cy = y + Math.sin(ang + bend) * len * 0.55;
      const w2 = Math.max(1.2, w * 0.62);
      const nx = -Math.sin(ang), ny = Math.cos(ang);
      shapes.push(`M${(x + nx * w / 2).toFixed(1)},${(y + ny * w / 2).toFixed(1)}` +
                  `Q${(cx + nx * (w + w2) / 4).toFixed(1)},${(cy + ny * (w + w2) / 4).toFixed(1)} ${(x2 + nx * w2 / 2).toFixed(1)},${(y2 + ny * w2 / 2).toFixed(1)}` +
                  `L${(x2 - nx * w2 / 2).toFixed(1)},${(y2 - ny * w2 / 2).toFixed(1)}` +
                  `Q${(cx - nx * (w + w2) / 4).toFixed(1)},${(cy - ny * (w + w2) / 4).toFixed(1)} ${(x - nx * w / 2).toFixed(1)},${(y - ny * w / 2).toFixed(1)}Z`);
      if (depth >= 2) {
        for (const k of [0.45, 0.8]) {
          const t = k, px = (1 - t) * (1 - t) * x + 2 * (1 - t) * t * cx + t * t * x2, py = (1 - t) * (1 - t) * y + 2 * (1 - t) * t * cy + t * t * y2;
          if (Math.cos(ang) !== 0) tips.push([px, py, depth]);
        }
      }
      if (depth >= 5 || len < 16) {
        tips.push([x2, y2, depth]);
        for (let k = 0; k < 3; k++) blossoms.push([x2 + (rand() - 0.5) * 18, y2 + (rand() - 0.5) * 14, 2.2 + rand() * 2.2]);
        return;
      }
      const n = depth < 2 ? 2 : (rand() < 0.4 ? 3 : 2);
      for (let i = 0; i < n; i++) {
        const spread = (n === 2 ? (i ? 1 : -1) * (0.38 + rand() * 0.3) : (i - 1) * (0.55 + rand() * 0.2));
        branch(x2, y2, ang + spread + (rand() - 0.5) * 0.2, len * (0.7 + rand() * 0.12), w2, depth + 1);
      }
      if (depth >= 3 && rand() < 0.6) blossoms.push([x2, y2, 2 + rand() * 2]);
    }
    // a short trunk that splits into three limbs, for a crown wide enough to hang many tags
    shapes.push('M276,532C284,500 284,460 287,414L315,414C317,460 316,500 324,532Z');
    branch(296, 442, -Math.PI / 2 - 0.62, 104, 18, 1);
    branch(301, 438, -Math.PI / 2 + 0.04, 96, 17, 1);
    branch(306, 442, -Math.PI / 2 + 0.66, 104, 18, 1);
    return { shapes, tips, blossoms };
  }

  function init(box, opts) {
    onOpen = opts && opts.onOpen;
    const rand = window.Orn.rng(518);
    const g = grow(rand);
    svg = el('svg', { viewBox: `0 0 ${W} ${H}`, 'aria-hidden': 'false' }, box);
    el('path', { d: 'M150,530C230,520 380,522 470,532', class: 'tree-ground' }, svg);
    el('path', { d: g.shapes.join(''), class: 'tree-trunk' }, svg);
    const bl = el('g', {}, svg);
    for (const [x, y, r] of g.blossoms) {
      const f = el('g', { transform: `translate(${x.toFixed(1)},${y.toFixed(1)})`, opacity: (0.55 + rand() * 0.4).toFixed(2) }, bl);
      for (let k = 0; k < 5; k++) {
        const a = k * Math.PI * 2 / 5;
        el('circle', { cx: (Math.cos(a) * r * 0.75).toFixed(1), cy: (Math.sin(a) * r * 0.75).toFixed(1), r: (r * 0.62).toFixed(1), class: 'tree-blossom' }, f);
      }
      el('circle', { r: (r * 0.35).toFixed(1), fill: '#F4C24F' }, f);
    }
    // places to hang tags: spread them out (alternate sides and heights), never two in the same spot
    const cand = g.tips.filter(([x, y]) => y < 400 && y > 60 && x > 36 && x < 564);
    cand.sort((a, b) => a[1] - b[1]);
    spots = [];
    const taken = [];
    const order = cand.map((c, i) => [c, ((i * 0.618034) % 1)]).sort((a, b) => a[1] - b[1]).map(x => x[0]);
    for (const c of order) {
      if (taken.some(([x, y]) => Math.abs(x - c[0]) < 30 && Math.abs(y - c[1]) < 44)) continue;
      taken.push(c); spots.push(c);
    }
    tagLayer = el('g', {}, svg);
    return svg;
  }

  function render(wishes, sealed, fresh) {
    if (!svg) return;
    while (tagLayer.firstChild) tagLayer.removeChild(tagLayer.firstChild);
    const list = wishes.slice(0, spots.length);
    list.forEach((w, i) => {
      const [x, y] = spots[i];
      const len = 16 + ((w.id * 7) % 14);
      const g = el('g', { class: `tag ${w.k}${fresh === w.id ? ' new' : ''}`, tabindex: '0', role: 'listitem',
                          'data-id': w.id, 'aria-label': `${GLYPH[w.k] || ''} ${w.s}: ${(w.b || '').slice(0, 80)}` }, tagLayer);
      el('rect', { x: x - 22, y: y - 4, width: 44, height: len + 66, fill: 'transparent' }, g);    // a finger-sized target
      const sw = el('g', { class: 'tag-sway' }, g);
      sw.style.transformOrigin = `${x.toFixed(1)}px ${y.toFixed(1)}px`;
      sw.style.setProperty('--sway-d', (3.8 + (w.id % 5) * 0.6) + 's');
      sw.style.setProperty('--sway-delay', (-(w.id % 7) * 0.7) + 's');
      el('line', { x1: x, y1: y, x2: x, y2: y + len, class: 'tag-string' }, sw);
      const ty = y + len;
      el('rect', { x: x - 13, y: ty, width: 26, height: 40, rx: 3.5, class: 'tag-body' }, sw);
      el('circle', { cx: x, cy: ty + 6, r: 2, fill: '#FFE7B5' }, sw);
      const t = el('text', { x, y: ty + 23, class: 'tag-glyph' }, sw); t.textContent = GLYPH[w.k] || '福';
      el('path', { d: `M${x - 5},${ty + 40}q-2,10 -6,17M${x + 5},${ty + 40}q2,10 6,17`, class: 'tag-tail', fill: 'none' }, sw);
      const open = () => onOpen && onOpen(w, g, [x, ty + 40]);
      g.addEventListener('click', open);
      g.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(); } });
    });
    if (sealed > 0) {                            // the sealed letters at the foot of the tree
      const g = el('g', { class: 'envelopes' }, tagLayer);
      const n = Math.min(sealed, 6);
      for (let k = 0; k < n; k++) {
        const x = 352 + k * 9, y = 506 - k * 5, r = -8 + k * 5;
        const e = el('g', { transform: `translate(${x},${y}) rotate(${r})` }, g);
        el('rect', { x: -15, y: -10, width: 30, height: 20, rx: 2, class: 'env-body' }, e);
        el('path', { d: 'M-15,-10L0,2L15,-10', class: 'env-flap' }, e);
        el('circle', { cx: 0, cy: 1, r: 3, class: 'env-seal' }, e);
      }
    }
    return { shown: list.length, more: Math.max(0, wishes.length - list.length) };
  }

  return { init, render, GLYPH };
})();
