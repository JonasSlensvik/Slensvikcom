/* The journey (2026-12-16): pick where you travel from, and a red thread is drawn from home to Luoyang in three
   steps: the flight to Beijing, the bullet train south, the taxi to the venue. Maps come from journey-data.js
   (ENEXT research/wedding/journey_map.py). Flights are what flies in December 2026 (china-panorama.com, 12 Sep 2026);
   trains and fares from the couple's March 2027 planner. window.Journey */
window.Journey = (function () {
  'use strict';
  const D = window.JOURNEY_DATA;
  const NS = 'http://www.w3.org/2000/svg';
  const L = () => (document.documentElement.lang === 'zh-Hans' ? 'zh' : 'en');
  const T = (o) => (o && typeof o === 'object' && 'en' in o ? o[L()] : o);

  const FLAGS = {
    no: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#BA0C2F"/><path d="M6 0h4v16H6zM0 6h22v4H0z" fill="#fff"/><path d="M7 0h2v16H7zM0 7h22v2H0z" fill="#00205B"/></svg>',
    se: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#006AA7"/><path d="M6 0h3v16H6zM0 6.5h22v3H0z" fill="#FECC00"/></svg>',
    dk: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#C8102E"/><path d="M6 0h3v16H6zM0 6.5h22v3H0z" fill="#fff"/></svg>',
    fi: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#fff"/><path d="M6 0h4v16H6zM0 6h22v4H0z" fill="#002F6C"/></svg>',
    es: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#AA151B"/><rect y="4" width="22" height="8" fill="#F1BF00"/></svg>',
    pt: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#DA291C"/><rect width="8.8" height="16" fill="#046A38"/><circle cx="8.8" cy="8" r="3" fill="#FFE900" stroke="#DA291C" stroke-width=".6"/></svg>',
    cn: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#EE1C25"/><path d="M4.4 2.2l.9 2.7h2.8l-2.3 1.7.9 2.7-2.3-1.7-2.3 1.7.9-2.7L.6 4.9h2.8z" fill="#FFFF00"/><g fill="#FFFF00"><circle cx="8.6" cy="1.6" r=".7"/><circle cx="10" cy="3.2" r=".7"/><circle cx="10" cy="5.6" r=".7"/><circle cx="8.6" cy="7.2" r=".7"/></g></svg>',
    other: '<svg viewBox="0 0 22 16"><rect width="22" height="16" fill="#E9DECB"/><circle cx="11" cy="8" r="5.6" fill="none" stroke="#33698A" stroke-width="1.2"/><path d="M5.4 8h11.2M11 2.4c-2.6 3-2.6 8.2 0 11.2M11 2.4c2.6 3 2.6 8.2 0 11.2" fill="none" stroke="#33698A" stroke-width=".9"/></svg>',
  };

  const RAIL = {
    en: { h: 'Bullet train to Luoyang', big: [['3½ h', 'a typical trip'], ['2 h 59', 'the fastest'], ['≈ 20', 'trains a day'], ['¥337–430', 'second class']],
          steps: ['From the airport to <b>Beijing West station</b> (北京西站): about an hour by taxi or DiDi, from Capital or Daxing.',
                  'A G-train to <b>Luoyang Longmen</b> (洛阳龙门). Book on Trip.com or the 12306 app with your passport; sales open about two weeks before.',
                  'Second class (3 + 2 seats) is fine; first class has more room. Big suitcases go on the racks at the end of each carriage.'] },
    zh: { h: '乘高铁到洛阳', big: [['约3.5小时', '一般车次'], ['2小时59分', '最快'], ['约20趟', '每天直达'], ['¥337–430', '二等座']],
          steps: ['从机场到<b>北京西站</b>：打车或滴滴约一小时（首都机场、大兴机场都一样）。',
                  '乘G字头高铁到<b>洛阳龙门站</b>。可在12306或携程用护照购票，一般提前约两周开售。',
                  '二等座就很舒服，一等座更宽敞。大件行李放在车厢两端的行李架上。'] },
  };
  const ARRIVE = {
    en: { h: 'To the venue', big: [['7 km', 'from the station'], ['15 min', 'by taxi']],
          steps: ['At Luoyang Longmen, take a taxi or DiDi to the <b>Yishui Grand Hotel</b>, on the east bank of the Yi.',
                  'The hotel offers station transfers; we will confirm the details for our guests.',
                  'Show the driver the address in Chinese with the taxi button in the venue section.'] },
    zh: { h: '到酒店', big: [['7公里', '离高铁站'], ['15分钟', '打车']],
          steps: ['到洛阳龙门站后，打车或滴滴到伊河东岸的<b>洛阳伊水大酒店</b>。',
                  '酒店提供接站服务，具体安排我们会再通知大家。',
                  '可以点上面“酒店”部分的按钮，把中文地址给司机看。'] },
  };

  const ORIGINS = [
    { id: 'no', name: { en: 'Norway', zh: '挪威' }, routes: ['OSL'],
      flights: [{ code: 'HU 770', route: { en: 'Oslo → Beijing Capital (PEK)', zh: '奥斯陆 → 北京首都机场' },
                  meta: { en: 'Hainan Airlines · once a week (Saturdays in the 2026–27 winter timetable)', zh: '海南航空 · 每周一班（2026–27冬季为周六）' }, dur: '≈ 9 h' }],
      note: { en: 'The only direct flight. On other days, one stop: via Copenhagen, Stockholm or Helsinki, which fly daily to Beijing, or via Istanbul or the Gulf.',
              zh: '这是唯一的直飞航班。其他日子可在哥本哈根、斯德哥尔摩或赫尔辛基转机（每天都有飞北京的航班），或经伊斯坦布尔、中东转机。' } },
    { id: 'se', name: { en: 'Sweden', zh: '瑞典' }, routes: ['ARN'],
      flights: [{ code: 'CA 912', route: { en: 'Stockholm Arlanda → Beijing Capital (PEK)', zh: '斯德哥尔摩 → 北京首都机场' }, meta: { en: 'Air China · daily', zh: '中国国航 · 每天' }, dur: '≈ 8 h 20' },
                { code: 'MU 290', route: { en: 'Stockholm → Shanghai Pudong (PVG)', zh: '斯德哥尔摩 → 上海浦东' }, meta: { en: 'China Eastern · three a week', zh: '东方航空 · 每周三班' }, dur: '≈ 10 h' }] },
    { id: 'dk', name: { en: 'Denmark', zh: '丹麦' }, routes: ['CPH'],
      flights: [{ code: 'CA 878', route: { en: 'Copenhagen → Beijing Capital (PEK)', zh: '哥本哈根 → 北京首都机场' }, meta: { en: 'Air China · daily', zh: '中国国航 · 每天' }, dur: '≈ 8 h 50' },
                { code: 'MU 708', route: { en: 'Copenhagen → Shanghai Pudong (PVG)', zh: '哥本哈根 → 上海浦东' }, meta: { en: 'China Eastern · three a week', zh: '东方航空 · 每周三班' }, dur: '≈ 10 h 15' }] },
    { id: 'fi', name: { en: 'Finland', zh: '芬兰' }, routes: ['HEL'],
      flights: [{ code: 'CZ 8172', route: { en: 'Helsinki → Beijing Daxing (PKX)', zh: '赫尔辛基 → 北京大兴机场' }, meta: { en: 'China Southern · daily', zh: '南方航空 · 每天' }, dur: '≈ 8 h 10' },
                { code: 'HO 1666', route: { en: 'Helsinki → Zhengzhou (CGO)', zh: '赫尔辛基 → 郑州' }, meta: { en: 'Juneyao Air · Wednesdays. Zhengzhou is 40 minutes from Luoyang by train.', zh: '吉祥航空 · 每周三。郑州到洛阳高铁只要40分钟。' }, dur: '≈ 8 h 10' }] },
    { id: 'es', name: { en: 'Spain', zh: '西班牙' }, routes: ['MAD', 'BCN'],
      flights: [{ code: 'CA 866', route: { en: 'Madrid → Beijing Capital (PEK)', zh: '马德里 → 北京首都机场' }, meta: { en: 'Air China · about 12 a week', zh: '中国国航 · 每周约12班' }, dur: '≈ 11 h' },
                { code: 'CA 846', route: { en: 'Barcelona → Beijing Capital (PEK)', zh: '巴塞罗那 → 北京首都机场' }, meta: { en: 'Air China · daily', zh: '中国国航 · 每天' }, dur: '≈ 11 h 15' }],
      note: { en: 'China Eastern also flies daily from Madrid and Barcelona to Shanghai.', zh: '东方航空每天也有从马德里和巴塞罗那飞上海的航班。' } },
    { id: 'pt', name: { en: 'Portugal', zh: '葡萄牙' }, routes: ['LIS'],
      flights: [{ code: 'JD 628', route: { en: 'Lisbon → Beijing Daxing (PKX)', zh: '里斯本 → 北京大兴机场' }, meta: { en: 'Beijing Capital Airlines · weekly, in the summer timetable only', zh: '首都航空 · 每周一班，仅夏秋季' }, dur: '≈ 12 h' },
                { code: 'JD 622', route: { en: 'Lisbon → Hangzhou (HGH)', zh: '里斯本 → 杭州' }, meta: { en: 'Beijing Capital Airlines · three a week, then a fast train', zh: '首都航空 · 每周三班，再转高铁' }, dur: '≈ 14 h 30' }],
      note: { en: 'Otherwise one stop: via Madrid, Paris, Frankfurt, Istanbul or the Gulf.', zh: '也可以经马德里、巴黎、法兰克福、伊斯坦布尔或中东转机。' } },
    { id: 'other', name: { en: 'Elsewhere', zh: '其他地方' }, routes: ['OSL', 'ARN', 'CPH', 'HEL', 'MAD', 'BCN', 'LIS'],
      flights: [],
      note: { en: 'Beijing has direct flights from most big European hubs, among them Frankfurt, Paris, London and Amsterdam. Zhengzhou and Xi\'an, both an hour or less from Luoyang by train, have a few international flights, and Shanghai many.',
              zh: '欧洲大部分大城市都有直飞北京的航班，如法兰克福、巴黎、伦敦、阿姆斯特丹。郑州和西安离洛阳都只要一小时左右的高铁，也有一些国际航班；上海的国际航班更多。' } },
    { id: 'cn', name: { en: 'Within China', zh: '国内' }, routes: [], skip: true,
      note: { en: 'Luoyang Longmen station is on the high-speed line between Zhengzhou and Xi\'an: about 40 minutes from Zhengzhou East, 1.5 hours from Xi\'an North and 3 to 4 hours from Beijing West. Luoyang Beijiao Airport (LYA) has domestic flights.',
              zh: '洛阳龙门站在郑西高铁上：郑州东站约40分钟，西安北站约1.5小时，北京西站3到4小时。洛阳北郊机场也有国内航班。' } },
  ];

  const STAGES = [
    { en: ['Fly to Beijing', 'the long hop'], zh: ['飞到北京', '最长的一段'] },
    { en: ['Bullet train', 'south to Luoyang'], zh: ['坐高铁', '南下洛阳'] },
    { en: ['Arrive', 'at the venue'], zh: ['到达', '婚礼酒店'] },
  ];

  let origin = 'no', stage = 0, played = false, auto = true, anim = 0;
  const el = (tag, attrs, parent) => {
    const n = document.createElementNS(NS, tag);
    for (const k in attrs || {}) n.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(n);
    return n;
  };
  const txt = (parent, x, y, s, cls, anchor) => {
    const t = el('text', { x, y, class: cls || 'jm-label', 'text-anchor': anchor || 'start' }, parent);
    t.textContent = s; return t;
  };

  // ── map 1: Europe → Beijing ──────────────────────────────────────────────────────────────────────────────────
  function drawWorld(box) {
    const W = D.world;
    box.innerHTML = '';
    const svg = el('svg', { viewBox: `0 0 ${W.w} ${W.h}`, role: 'img', 'aria-label': 'Flights from Europe to Beijing', class: 'jm-world' }, box);
    el('rect', { width: W.w, height: W.h, class: 'jm-sea' }, svg);
    el('path', { d: W.grat, class: 'jm-grat' }, svg);
    el('path', { d: W.land, class: 'jm-land' }, svg);
    for (const k of ['huang', 'yangtze']) if (W.rivers[k]) el('path', { d: W.rivers[k], class: 'jm-river' }, svg);
    const faint = el('g', {}, svg), live = el('g', {}, svg);
    for (const k in W.routes) el('path', { d: W.routes[k].d, class: 'jm-route' }, faint);
    const o = ORIGINS.find(x => x.id === origin);
    const threads = (o.routes || []).map(k => el('path', { d: W.routes[k].d, class: 'jm-thread', 'data-o': k }, live));
    const cities = el('g', {}, svg);
    const place = { OSL: [8, -7], ARN: [8, 4], CPH: [-8, 14, 'end'], HEL: [8, -6], MAD: [-6, 16, 'end'], BCN: [8, 13], LIS: [-8, -6, 'end'] };
    for (const k of Object.keys(place)) {
      const c = W.cities[k], on = (o.routes || []).includes(k);
      const g = el('g', { class: 'jm-city' + (on ? ' on' : '') }, cities);
      el('circle', { cx: c.xy[0], cy: c.xy[1], r: on ? 8 : 5.5 }, g);
      txt(g, c.xy[0] + place[k][0] * 1.7, c.xy[1] + place[k][1] * 1.7, T(c), null, place[k][2]);
    }
    // Beijing and Luoyang
    const bj = W.cities.PEK, ly = W.cities.LY;
    const gb = el('g', { class: 'jm-city on' }, cities);
    el('circle', { cx: bj.xy[0], cy: bj.xy[1], r: 8 }, gb);
    txt(gb, bj.xy[0] + 14, bj.xy[1] - 12, L() === 'zh' ? '北京' : 'Beijing');
    const gl = el('g', {}, cities);
    el('circle', { cx: ly.xy[0], cy: ly.xy[1], r: 16, fill: 'var(--red)', opacity: '.18' }, gl);
    el('circle', { cx: ly.xy[0], cy: ly.xy[1], r: 7, fill: 'var(--red)' }, gl);
    txt(gl, ly.xy[0] - 16, ly.xy[1] + 28, L() === 'zh' ? '洛阳' : 'Luoyang', 'jm-label big', 'end');
    txt(svg, 200, 330, L() === 'zh' ? '欧洲' : 'Europe', 'jm-label big', 'middle').setAttribute('opacity', '.5');
    txt(svg, 760, 360, L() === 'zh' ? '中国' : 'China', 'jm-label big', 'middle').setAttribute('opacity', '.5');
    const plane = el('path', { d: 'M9,0L-4,-1.6L-7,-7H-8.6L-6.6,-1.6L-10.5,-1.2L-12,-4H-13.2L-12.2,0L-13.2,4H-12L-10.5,1.2L-6.6,1.6L-8.6,7H-7L-4,1.6Z', fill: 'var(--red)', class: 'jm-mover' }, svg);
    plane.style.opacity = threads.length ? 1 : 0;
    return { svg, threads, mover: plane, scale: 2.3 };
  }

  // ── map 2: the North China plain ─────────────────────────────────────────────────────────────────────────────
  function drawChina(box) {
    const C = D.china;
    box.innerHTML = '';
    const svg = el('svg', { viewBox: `0 0 ${C.w} ${C.h}`, role: 'img', 'aria-label': 'The high-speed line from Beijing to Luoyang' }, box);
    el('rect', { width: C.w, height: C.h, class: 'jm-sea' }, svg);
    el('path', { d: C.land, class: 'jm-land' }, svg);
    for (const k in C.rivers) el('path', { d: C.rivers[k], class: 'jm-river', 'stroke-width': k === 'huang' ? 2.2 : 1.6 }, svg);
    const zh = L() === 'zh';
    txt(svg, C.labels.huang[0] + 30, C.labels.huang[1] - 30, zh ? '黄河' : 'Yellow River', 'jm-label water', 'middle');
    txt(svg, C.labels.bohai[0], C.labels.bohai[1], zh ? '渤海' : 'Bohai Sea', 'jm-label water', 'middle');
    txt(svg, C.labels.yellow_sea[0], C.labels.yellow_sea[1], zh ? '黄海' : 'Yellow Sea', 'jm-label water', 'middle');
    el('path', { d: C.rail_west, class: 'jm-rail-faint' }, svg);
    el('path', { d: C.rail, class: 'jm-rail' }, svg);
    el('path', { d: C.rail, class: 'jm-rail-in' }, svg);
    const thread = el('path', { d: C.rail, class: 'jm-thread', 'stroke-width': 3 }, svg);
    const ap = { PEK: [7, -4], PKX: [7, 12], CGO: [7, 14], XIY: [-7, 15, 'end'] };
    for (const k in C.airports) {
      const a = C.airports[k], g = el('g', { class: 'jm-airport' }, svg);
      el('rect', { x: a.xy[0] - 3, y: a.xy[1] - 3, width: 6, height: 6, rx: 1 }, g);
      txt(g, a.xy[0] + ap[k][0], a.xy[1] + ap[k][1], k, 'jm-label', ap[k][2]);
    }
    const st = { bjw: [10, 4], sjz: [10, 4], zzd: [10, -8], lym: [0, 26, 'middle'], xab: [0, -12, 'middle'] };
    for (const k in C.stations) {
      const s = C.stations[k], g = el('g', { class: 'jm-station' + (k === 'lym' || k === 'bjw' ? ' main' : '') }, svg);
      el('circle', { cx: s.xy[0], cy: s.xy[1], r: k === 'lym' || k === 'bjw' ? 6 : 4.2 }, g);
      txt(g, s.xy[0] + st[k][0], s.xy[1] + st[k][1], zh ? s.zh : s.en, 'jm-label' + (k === 'lym' || k === 'bjw' ? ' big' : ''), st[k][2]);
    }
    // Shanghai is off the map: a pointer
    const sh = C.shanghai;
    txt(svg, Math.min(sh[0], C.w - 12), C.h - 14, (zh ? '上海 ↘' : 'Shanghai ↘'), 'jm-label', 'end');
    const train = el('g', { class: 'jm-mover' }, svg);
    el('path', { d: 'M-16,-4.5H6C11,-4.5 15,-2 17,0C15,2 11,4.5 6,4.5H-16Z', fill: 'var(--card)', stroke: 'var(--ink)', 'stroke-width': 1.3 }, train);
    el('path', { d: 'M-16,1.2H14', stroke: 'var(--red)', 'stroke-width': 1.6 }, train);
    el('path', { d: 'M5,-3.6C9,-3.6 12,-2 13.5,-0.6H5Z', fill: 'var(--sky)' }, train);
    return { svg, threads: [thread], mover: train, scale: 1.3 };
  }

  // ── map 3: Longmen ───────────────────────────────────────────────────────────────────────────────────────────
  function drawLocal(box, opts) {
    const M = D.local, zh = L() === 'zh';
    box.innerHTML ? (box.innerHTML = '') : null;
    const svg = box.tagName.toLowerCase() === 'svg' ? box : el('svg', {}, box);
    while (svg.firstChild) svg.removeChild(svg.firstChild);
    svg.setAttribute('viewBox', `0 0 ${M.w} ${M.h}`);
    el('rect', { width: M.w, height: M.h, class: 'jm-sea' }, svg);
    // the two hills of the Dragon Gate, either side of the river
    el('path', { d: 'M150,560C170,470 215,400 262,360C290,345 300,420 296,470C292,520 280,545 268,560Z', class: 'jm-hill' }, svg);
    el('path', { d: 'M330,560C326,500 322,440 334,410C352,380 400,400 430,440C460,480 470,530 470,560Z', class: 'jm-hill' }, svg);
    for (const r of M.roads) el('path', { d: r.d, class: 'jm-road' + (r.k === 'motorway' ? ' motorway' : '') }, svg);
    el('path', { d: M.river, fill: 'none', stroke: 'color-mix(in srgb, var(--sky) 26%, var(--map-sea))', 'stroke-width': 26, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, svg);
    el('path', { d: M.river, fill: 'none', stroke: 'color-mix(in srgb, var(--sky) 45%, transparent)', 'stroke-width': 1.2, 'stroke-dasharray': '6 8' }, svg);
    el('path', { d: M.rail, class: 'jm-rail', 'stroke-width': 3.2 }, svg);
    el('path', { d: M.rail, class: 'jm-rail-in', 'stroke-width': 1.2 }, svg);
    const P = M.places;
    // the taxi: station → down Longmen Avenue → across to the east bank (schematic)
    const s = P.station.xy, v = P.venue.xy;
    const car = el('path', { d: `M${s[0]},${s[1]}C${s[0] + 40},${s[1] + 120} ${v[0] - 160},${v[1] - 150} ${v[0] - 70},${v[1] - 40}S${v[0] - 10},${v[1]} ${v[0]},${v[1]}`, class: 'jm-car' }, svg);
    const thread = el('path', { d: car.getAttribute('d'), class: 'jm-thread', 'stroke-width': 2.6 }, svg);
    const rl = M.river_label || [236, 300, -62];
    txt(svg, rl[0], rl[1] + 4, zh ? '伊河' : 'Yi River', 'jm-label water', 'middle').setAttribute('transform', `rotate(${rl[2]} ${rl[0]} ${rl[1]})`);
    txt(svg, 205, 520, zh ? '龙门山' : 'West Hill', 'jm-label water', 'middle');
    txt(svg, 410, 530, zh ? '香山' : 'East Hill', 'jm-label water', 'middle');
    const lab = {
      station: [4, 24, 'start'], north_gate: [-10, 4, 'end'], west: [-12, 4, 'end'], fengxian: [-12, 5, 'end'],
      xiangshan: [12, 4, 'start'], baiyuan: [12, 4, 'start'], east: [12, 6, 'start'], east_gate: [-4, 22, 'middle'],
    };
    const names = {
      station: { en: 'Luoyang Longmen station', zh: '洛阳龙门站' }, north_gate: { en: 'North entrance', zh: '北门' },
      west: { en: 'West Hill caves', zh: '西山石窟' }, fengxian: { en: 'Great Buddha (Fengxian)', zh: '奉先寺大佛' },
      xiangshan: { en: 'Xiangshan Temple', zh: '香山寺' }, baiyuan: { en: "Bai Juyi's garden", zh: '白园' },
      east: { en: 'East Hill caves', zh: '东山石窟' }, east_gate: { en: 'East entrance', zh: '东门' },
    };
    for (const k in lab) {
      const p = P[k], g = el('g', { class: 'jm-place' + (['west', 'fengxian', 'east'].includes(k) ? ' cave' : '') }, svg);
      el('circle', { cx: p.xy[0], cy: p.xy[1], r: k === 'station' ? 5.5 : 4 }, g);
      txt(g, p.xy[0] + lab[k][0], p.xy[1] + lab[k][1], T(names[k]), null, lab[k][2]);
    }
    const gv = el('g', { class: 'jm-place venue' }, svg);
    el('circle', { cx: v[0], cy: v[1], r: 15, fill: 'var(--red)', opacity: '.16' }, gv);
    el('circle', { cx: v[0], cy: v[1], r: 7 }, gv);
    txt(gv, v[0] + 14, v[1] - 8, zh ? '洛阳伊水大酒店' : 'Yishui Grand Hotel');
    txt(gv, v[0] + 14, v[1] + 8, zh ? '婚礼在这里' : 'the wedding', 'jm-legend');
    // scale, north, credit
    const kx = 24, ky = M.h - 26;
    el('path', { d: `M${kx},${ky}h${M.km}`, stroke: 'var(--ink-3)', 'stroke-width': 2 }, svg);
    el('path', { d: `M${kx},${ky - 4}v8M${kx + M.km},${ky - 4}v8`, stroke: 'var(--ink-3)', 'stroke-width': 1.5 }, svg);
    txt(svg, kx + M.km / 2, ky - 8, '1 km', 'jm-scale', 'middle');
    el('path', { d: `M${M.w - 30},40l-7,16l7,-5l7,5z`, fill: 'var(--ink-3)' }, svg);
    txt(svg, M.w - 30, 34, 'N', 'jm-scale', 'middle');
    txt(svg, M.w - 12, M.h - 12, '© OpenStreetMap', 'jm-scale', 'end');
    const taxi = el('g', { class: 'jm-mover' }, svg);
    el('rect', { x: -9, y: -5, width: 18, height: 10, rx: 3, fill: '#F2C14E', stroke: 'var(--ink)', 'stroke-width': 1.2 }, taxi);
    el('rect', { x: -3, y: -8, width: 6, height: 3, rx: 1, fill: 'var(--ink)' }, taxi);
    if (opts && opts.static) { taxi.remove(); thread.remove(); }
    return { svg, threads: [thread], mover: taxi, scale: 1.1 };
  }

  // ── animation: draw the thread, carry the mover along it ────────────────────────────────────────────────────
  function play(map, dur, done) {
    cancelAnimationFrame(anim);
    const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
    const lens = map.threads.map(p => p.getTotalLength());
    map.threads.forEach((p, i) => { p.style.strokeDasharray = lens[i]; p.style.strokeDashoffset = lens[i]; });
    const t0 = performance.now();
    const main = map.threads[0];
    function step(now) {
      const k = reduced ? 1 : Math.min(1, (now - t0) / dur);
      const e = k < 0.5 ? 2 * k * k : 1 - Math.pow(-2 * k + 2, 2) / 2;
      map.threads.forEach((p, i) => { p.style.strokeDashoffset = lens[i] * (1 - e); });
      if (main && map.mover) {
        const l = lens[0] * e, a = main.getPointAtLength(Math.max(0, l - 1)), b = main.getPointAtLength(Math.min(lens[0], l + 1));
        const ang = Math.atan2(b.y - a.y, b.x - a.x) * 180 / Math.PI;
        const p = main.getPointAtLength(l);
        map.mover.setAttribute('transform', `translate(${p.x.toFixed(1)},${p.y.toFixed(1)}) rotate(${ang.toFixed(1)}) scale(${map.scale})`);
      }
      if (k < 1) anim = requestAnimationFrame(step); else if (done) done();
    }
    anim = requestAnimationFrame(step);
  }

  let maps = [];
  function renderStage(i, animate) {
    stage = i;
    const boxes = ['jmapWorld', 'jmapChina', 'jmapLocal'].map(id => document.getElementById(id));
    boxes.forEach((b, k) => { b.hidden = k !== i; });
    document.querySelectorAll('#stages button').forEach((b, k) => b.setAttribute('aria-selected', k === i ? 'true' : 'false'));
    if (!maps[i]) maps[i] = [drawWorld, drawChina, drawLocal][i](boxes[i]);
    renderText();
    const m = maps[i];
    if (animate) play(m, i === 0 ? 3200 : 2600, () => {
      if (auto && i < 2 && !(i === 0 && current().skip)) setTimeout(() => { if (auto && stage === i) renderStage(i + 1, true); }, 1300);
    });
    else play(m, 1, null);
  }

  function current() { return ORIGINS.find(o => o.id === origin); }

  function renderText() {
    const box = document.getElementById('journeyText');
    const o = current(), lg = L();
    let h = '';
    if (stage === 0) {
      h += `<div class="jt-card"><h3>${lg === 'zh' ? '从' + o.name.zh + '飞北京' : (o.id === 'cn' ? 'Within China' : o.id === 'other' ? 'From elsewhere' : 'From ' + o.name.en)}</h3>`;
      if (o.flights && o.flights.length) {
        h += '<div class="jt-flights">' + o.flights.map(f => `<div class="flight"><span class="code">${f.code}</span><span class="route">${T(f.route)}</span><span class="dur">${f.dur}</span><span class="meta">${T(f.meta)}</span></div>`).join('') + '</div>';
      }
      if (o.note) h += `<p>${T(o.note)}</p>`;
      h += `<p class="jt-note">${lg === 'zh' ? '入境：挪威、瑞典、丹麦、芬兰、西班牙、葡萄牙等国公民可免签入境中国，最长30天，政策至2028年12月31日。' : 'No visa needed: Norwegian, Swedish, Danish, Finnish, Spanish and Portuguese passports get 30 days visa-free until 31 December 2028.'}</p></div>`;
    } else {
      const S = (stage === 1 ? RAIL : ARRIVE)[lg];
      h += `<div class="jt-card"><h3>${S.h}</h3><div class="jt-big">${S.big.map(([b, s]) => `<div><b>${b}</b><span>${s}</span></div>`).join('')}</div>`;
      h += `<ul class="jt-steps">${S.steps.map(x => `<li>${x}</li>`).join('')}</ul>`;
      if (stage === 1 && o.id === 'fi') h += `<p class="jt-note">${lg === 'zh' ? '从郑州出发：郑州东站到洛阳龙门站约36分钟，每天约100趟。' : 'Coming via Zhengzhou: Zhengzhou East → Luoyang Longmen takes about 36 minutes, with around 100 trains a day.'}</p>`;
      if (stage === 1 && o.id === 'cn') h += `<p class="jt-note">${T(o.note)}</p>`;
      h += '</div>';
    }
    box.innerHTML = h;
  }

  function renderOrigins() {
    const box = document.getElementById('origins');
    box.innerHTML = ORIGINS.map(o => `<button class="origin" role="tab" type="button" data-o="${o.id}" aria-selected="${o.id === origin}"><span class="flag">${FLAGS[o.id]}</span>${T(o.name)}</button>`).join('');
    const st = document.getElementById('stages');
    st.innerHTML = STAGES.map((s, i) => `<li class="stage"><button type="button" role="tab" aria-selected="${i === stage}" data-s="${i}"><span class="n">${i + 1}</span><b>${s[L()][0]}</b><small>${s[L()][1]}</small></button></li>`).join('');
  }

  function choose(id) {
    origin = id; auto = false;
    try { localStorage.setItem('wedding.origin', id); } catch (e) {}
    maps[0] = null;                  // the world map shows the chosen threads
    document.querySelectorAll('#origins .origin').forEach(b => b.setAttribute('aria-selected', b.dataset.o === id ? 'true' : 'false'));
    renderStage(current().skip ? 1 : 0, true);
  }

  function init() {
    if (!D) return;
    try { const o = localStorage.getItem('wedding.origin'); if (ORIGINS.some(x => x.id === o)) origin = o; } catch (e) {}
    renderOrigins();
    document.getElementById('origins').addEventListener('click', (e) => { const b = e.target.closest('.origin'); if (b) choose(b.dataset.o); });
    document.getElementById('stages').addEventListener('click', (e) => { const b = e.target.closest('button[data-s]'); if (b) { auto = false; renderStage(+b.dataset.s, true); } });
    renderStage(0, false);
    const io = new IntersectionObserver((es) => {
      if (es.some(x => x.isIntersecting) && !played) { played = true; renderStage(current().skip ? 1 : 0, true); io.disconnect(); }
    }, { threshold: 0.35 });
    io.observe(document.getElementById('journeyBox'));
    const lm = document.getElementById('localMap');
    if (lm) drawLocal(lm, { static: true });
  }

  function relang() {             // redraw everything in the other language
    maps = [];
    renderOrigins();
    renderStage(stage, false);
    const lm = document.getElementById('localMap');
    if (lm) drawLocal(lm, { static: true });
  }

  return { init, relang, origins: ORIGINS };
})();
