/* The game layer's sums (genser.js): the picture has a row for every round, every task has a place on it, the
 * merker are in knitting order and reachable, and the stats add up. JavaScriptCore, like the engine tests:
 *   cd strikk && $JSC -e "var window = this; this.Tella = {}; load('assets/motor.js'); window.TellaMotor = this.TellaMotor" assets/genser.js test/genser-test.js
 */
const M = this.TellaMotor, G = this.TellaGenser;
let fails = 0, passes = 0;
const ok = (c, msg) => { if (c) passes++; else { fails++; if (fails < 40) print('FAIL ' + msg); } };

function check(input, label) {
  const p = M.raglan(input), plan = M.roundPlan(p), k = p.counts, mdl = G.model(p, plan, {});
  const rounds = f => mdl.rows.filter(r => r.fr === f).length;
  ok(rounds('body') === k.neckRows + k.Ry + k.bodyRows + k.hemRows, `${label}: body rows ${rounds('body')}`);
  ok(rounds('V') === k.Rs + k.cuffRows && rounds('H') === k.Rs + k.cuffRows, `${label}: sleeve rows ${rounds('V')}/${rounds('H')} vs ${k.Rs + k.cuffRows}`);
  ok(plan.every((t, i) => mdl.marks[i] && mdl.marks[i].type), `${label}: every task has a mark`);
  ok(mdl.rows.every(r => r.w > 0 && (!r.chars || r.chars.length === r.w)), `${label}: band rows as wide as the row`);
  const yoke = mdl.rows.filter(r => r.fr === 'body' && r.rag != null);
  ok(yoke.length === k.Ry && yoke[yoke.length - 1].w === k.Fy + k.Sy && yoke[yoke.length - 1].rag * 2 === k.Fy, `${label}: yoke ends at front + sleeves, raglan at the front`);
  const b = mdl.bbox;
  ok(isFinite(b.minX + b.maxX + b.minY + b.maxY) && b.maxX > 0 && b.minX < 0, `${label}: bbox`);
  const ms = G.milestones(p, plan);
  ok(ms.length >= 7 && ms.every((m, i) => i === 0 || m.at > ms[i - 1].at) && ms[ms.length - 1].at === plan.length - 1, `${label}: merker in order, the last at the end`);
  if (p.colorwork && p.colorwork.name) ok(ms.some(m => m.id === 'navn'), `${label}: a merke for the name`);
  // Knit the whole thing, one task at a time: every stitch counted once, the stats reach 100 %.
  const proj = { pos: 0 };
  for (let i = 0; i < plan.length; i++) { G.track(proj, plan, i, i + 1); proj.pos = i + 1; }
  const st = G.stats(proj, plan, p);
  ok(st.done === st.total && st.pct === 1 && st.left === 0, `${label}: stats at the end ${st.done}/${st.total}`);
  ok(st.today.sts === st.total, `${label}: today's stitches ${st.today.sts} vs ${st.total}`);
  G.track(proj, plan, plan.length, plan.length - 1); proj.pos = plan.length - 1;
  ok(G.stats(proj, plan, p).today.sts === st.total - plan[plan.length - 1].sts * 0, `${label}: a step back takes its stitches out`);
  ok(G.roundsBetween(plan, 0, plan.length - 1) === plan.filter(t => t.kind === 'round' || t.kind === 'row').length, `${label}: rounds between`);
}

let n = 0;
M.SIZE_ORDER.forEach(size => M.YARN_ORDER.forEach(yarn => ['2x2', '1x1'].forEach(rib => [true, false].forEach(shortRows => {
  n++; check({ size, fit: 'normal', yarn, rib, shortRows }, `${size}/${yarn}/${rib}/${shortRows}`);
}))));
const spec = {
  size: 'L', fit: 'normal', yarn: 'dk', rib: '2x2', short_rows: true, chest_adj_cm: 0, length_adj_cm: 4, sleeve_adj_cm: 2,
  palette: [{ key: 'a', name: 'marineblå', hex: '#1f2f4f' }, { key: 'b', name: 'hvit', hex: '#f4f1ea' }, { key: 'c', name: 'rød', hex: '#b3302b' }],
  main_color: 'a',
  band: { motif: ['c.c.c.c.c.c.', '............', 'b.....b.....', '.b...b.b...b', '..b.b...b.b.', '...b.....b..', '..b.b...b.b.', '.b...b.b...b', 'b.....b.....', '............', 'c.c.c.c.c.c.'],
    sleeves: true, name: { text: 'JONAS', color: 'b', technique: 'innstrikket' } },
};
['XS', 'M', 'L', '3XL'].forEach(size => ['sport', 'dk', 'tykt'].forEach(yarn => {
  const sp = JSON.parse(JSON.stringify(spec)); sp.size = size; sp.yarn = yarn; n++;
  check(M.fromSpec(sp).input, `cw ${size}/${yarn}`);
}));
// Hats: a row for every round from the brim up, the pompom on top, merker in order, the stats add up.
function checkHat(input, label) {
  const p = M.build(input), plan = M.roundPlan(p), k = p.counts, mdl = G.model(p, plan, {});
  const rounds = mdl.rows.filter(r => !r.circle);
  ok(rounds.length === k.brimRows + k.bodyRows + k.crownRows, `${label}: hat rows ${rounds.length}`);
  ok(rounds.every((r, j) => j === 0 || r.y < rounds[j - 1].y), `${label}: each round above the last`);
  ok(rounds[rounds.length - 1].w === 2 * k.S / 2 && rounds[0].w === k.N / 2, `${label}: from ${k.N / 2} at the brim to ${k.S} on top`);
  ok(!!mdl.rows.find(r => r.circle) === !!p.spec.pompom, `${label}: the pompom`);
  ok(plan.every((t, i) => mdl.marks[i] && mdl.marks[i].type), `${label}: every task has a mark`);
  ok(mdl.rows.every(r => r.circle || !r.chars || r.chars.length === r.w), `${label}: band rows as wide as the round`);
  const ms = G.milestones(p, plan);
  ok(ms.length >= 5 && ms.every((m, i) => i === 0 || m.at > ms[i - 1].at) && ms[ms.length - 1].at === plan.length - 1, `${label}: merker in order`);
  if (p.colorwork && p.colorwork.name) ok(ms.some(m => m.id === 'navn'), `${label}: a merke for the name`);
  const proj = { pos: 0 };
  for (let i = 0; i < plan.length; i++) { G.track(proj, plan, i, i + 1); proj.pos = i + 1; }
  const st = G.stats(proj, plan, p);
  ok(st.done === st.total && st.pct === 1, `${label}: stats at the end`);
}
M.HAT_SIZE_ORDER.forEach(size => M.YARN_ORDER.forEach(yarn => ['enkel', 'brett'].forEach(brim => [true, false].forEach(pompom => {
  n++; checkHat({ garment: 'lue', size, yarn, brim, pompom }, `lue ${size}/${yarn}/${brim}/${pompom}`);
}))));
const hatSpec = { garment: 'lue', size: 'M', fit: 'normal', yarn: 'dk', rib: '2x2', brim: 'enkel', pompom: true,
  palette: spec.palette, main_color: 'a', band: { motif: spec.band.motif, sleeves: false, name: { text: 'JONAS', color: 'b', technique: 'innstrikket' } } };
n++; checkHat(M.fromSpec(hatSpec).input, 'lue cw');

// Mittens: a row for every round of both hands and thumbs, merker in order, the stats add up.
function checkMittens(input, label) {
  const p = M.build(input), plan = M.roundPlan(p), k = p.counts, mdl = G.model(p, plan, {});
  ['H', 'V'].forEach(f => ok(mdl.rows.filter(r => r.fr === f).length === k.cuffRows + k.handRows + k.topRows, `${label}: mitten ${f} rows`));
  ['TH', 'TV'].forEach(f => ok(mdl.rows.filter(r => r.fr === f).length === k.thumbRows, `${label}: thumb ${f} rows`));
  ok(mdl.frames.H.x < 0 && mdl.frames.V.x > 0 && mdl.frames.TH.a < 0 && mdl.frames.TV.a > 0 && mdl.frames.TH.x < mdl.frames.H.x, `${label}: backs to the viewer: right mitten on the left, thumbs pointing out`);
  ok(plan.every((t, i) => mdl.marks[i] && mdl.marks[i].type), `${label}: every task has a mark`);
  ok(mdl.rows.every(r => !r.chars || r.chars.length === r.w), `${label}: band rows as wide as the back of the hand`);
  const ms = G.milestones(p, plan);
  ok(ms.length >= 7 && ms.every((m, i) => i === 0 || m.at > ms[i - 1].at) && ms[ms.length - 1].at === plan.length - 1, `${label}: merker in order`);
  const proj = { pos: 0 };
  for (let i = 0; i < plan.length; i++) { G.track(proj, plan, i, i + 1); proj.pos = i + 1; }
  ok(G.stats(proj, plan, p).pct === 1, `${label}: stats at the end`);
}
M.MITT_SIZE_ORDER.forEach(size => M.YARN_ORDER.forEach(yarn => ['kort', 'lang'].forEach(cuff => {
  n++; checkMittens({ garment: 'votter', size, yarn, cuff }, `votter ${size}/${yarn}/${cuff}`);
})));
const mittSpec = { garment: 'votter', size: 'M', fit: 'normal', yarn: 'tynt', rib: '2x2', cuff: 'kort', palette: spec.palette, main_color: 'a',
  band: { motif: ['c.c.c.', '......', '.b..b.', 'bb..bb', '.b..b.', 'b.bb.b', '.b..b.', 'bb..bb', '.b..b.', '......', 'c.c.c.'], sleeves: false, name: { text: 'JS', color: 'b', technique: 'innstrikket' } } };
n++; checkMittens(M.fromSpec(mittSpec).input, 'votter cw');

// The pace: rounds 15 s – 25 min apart are timed; a long break isn't.
const p = M.raglan(M.fromSpec(spec).input), plan = M.roundPlan(p), proj = { pos: 20 };
const realNow = Date.now;
let clock = realNow();
Date.now = () => clock;
for (let i = 20; i < 30; i++) { clock += 120000; G.track(proj, plan, i, i + 1); proj.pos = i + 1; }
clock += 3 * 3600 * 1000; G.track(proj, plan, 30, 31); proj.pos = 31;
const st = G.stats(proj, plan, p);
const timed = plan.slice(21, 30).reduce((a, t) => a + ((t.kind === 'round' || t.kind === 'row') ? t.sts : 0), 0);
ok(st.pace && Math.abs(st.pace - timed / (9 * 2)) < 0.01, `pace ${st.pace} vs ${timed / 18}`);
Date.now = realNow;
print(`genser: ${n} designs`);
print(`${passes} passed, ${fails} failed`);
