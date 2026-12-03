/* Round-plan tests for motor.js (JavaScriptCore): the tracker walks roundPlan(), so it must agree with the
 * simulator round for round.   cd strikk && $JSC -e "load('assets/motor.js')" test/plan-test.js [-- show]
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; if (fails < 40) print('FAIL ' + msg); } };

function checkPlan(p, label) {
  const plan = T.roundPlan(p), k = p.counts;
  // Rounds per piece and phase equal the simulator's rows.
  const m = new T.Machine();
  p.sections.forEach(sec => sec.steps.forEach(x => { m.step = x.id; x.ops.forEach(o => m.run(o, x.phase)); }));
  const count = (piece, phase) => plan.filter(t => t.kind === 'round' && t.piece === piece && t.phase === phase).length;
  [['kropp', 'hals'], ['kropp', 'baerestykke'], ['kropp', 'bol'], ['ermeV', 'erme'], ['ermeH', 'erme']].forEach(([piece, phase]) => {
    const want = (m.pieces[piece].rows[phase] || 0);
    ok(count(piece, phase) === want, `${label}: ${piece}/${phase} has ${count(piece, phase)} rounds, the simulator ${want}`);
  });
  ok(plan.filter(t => t.kind === 'row').length === (k.turns ? 2 * k.turns.length : 0), `${label}: short rows`);
  // Each step ends on the count its text promises.
  p.sections.forEach(sec => sec.steps.forEach(x => {
    if (!x.claim || x.claim.off) return;
    const last = plan.filter(t => t.step === x.id).pop();
    ok(last && last.sts === x.claim.total, `${label}: step ${x.id} ends on ${last && last.sts}, claims ${x.claim.total}`);
  }));
  // Increase and decrease rounds.
  ok(plan.filter(t => /^Økeomgang/.test(t.title)).length === k.both + k.bodyOnly + k.sleeveOnly, `${label}: increase rounds`);
  ok(plan.filter(t => t.title === 'Fellingsomgang').length === 2 * k.D, `${label}: decrease rounds`);
  // Every task is readable, ordered, and the plan ends with finishing.
  ok(plan.every((t, i) => t.i === i && t.title && t.text && t.part && t.ofStep && t.ofStep[0] >= 1), `${label}: task fields`);
  ok(plan[0].title === 'Legg opp' && plan[plan.length - 1].kind === 'action', `${label}: starts with cast-on, ends with an action`);
  ok(plan.filter(t => t.off).length === 3, `${label}: three bind-offs (body, two sleeves)`);
  // Colourwork: segments cover each round exactly.
  plan.filter(t => t.cw).forEach(t => {
    const n = t.cw.segs.reduce((a, s) => a + (s.to - s.from), 0);
    const r = t.cw.segs.reduce((a, s) => a + s.rle.reduce((b, x) => b + x[1], 0), 0);
    if (n !== t.sts || r !== t.sts) ok(false, `${label}: band round ${t.cw.r} covers ${n}/${r} of ${t.sts}`);
  });
  if (p.colorwork) ok(plan.filter(t => t.cw).length === p.colorwork.H * (p.colorwork.sleeve ? 3 : 1), `${label}: band rounds`);
  return plan;
}

let combos = 0;
T.SIZE_ORDER.forEach(size => T.FIT_ORDER.forEach(fit => T.YARN_ORDER.forEach(yarn => ['2x2', '1x1'].forEach(rib => [true, false].forEach(shortRows => {
  combos++;
  checkPlan(T.raglan({ size, fit, yarn, rib, shortRows }), `${size}/${fit}/${yarn}/${rib}/${shortRows}`);
})))));

// A colourwork design with a name.
const spec = {
  size: 'L', fit: 'normal', yarn: 'dk', rib: '2x2', short_rows: true, chest_adj_cm: 0, length_adj_cm: 4, sleeve_adj_cm: 2,
  palette: [{ key: 'a', name: 'marineblå', hex: '#1f2f4f' }, { key: 'b', name: 'hvit', hex: '#f4f1ea' }, { key: 'c', name: 'rød', hex: '#b3302b' }],
  main_color: 'a',
  band: { motif: ['c.c.c.c.c.c.', '............', 'b.....b.....', '.b...b.b...b', '..b.b...b.b.', '...b.....b..', '..b.b...b.b.', '.b...b.b...b', 'b.....b.....', '............', 'c.c.c.c.c.c.'],
    sleeves: true, name: { text: 'JONAS', color: 'b', technique: 'innstrikket' } },
};
['XS', 'M', 'L', '3XL'].forEach(size => ['sport', 'dk'].forEach(yarn => {
  const sp = JSON.parse(JSON.stringify(spec)); sp.size = size; sp.yarn = yarn;
  const pl = checkPlan(T.raglan(T.fromSpec(sp).input), `cw ${size}/${yarn}`);
  ok(pl.some(t => t.cw && t.cw.segs.some(s => s.label === 'Navnefeltet')), `cw ${size}/${yarn}: name panel segment`);
}));
print(`round plan: ${combos} plain combinations + 8 colourwork designs`);
print(`${passes} passed, ${fails} failed`);

if (typeof arguments !== 'undefined' && arguments.indexOf('show') >= 0) {
  const p = T.raglan(T.fromSpec(spec).input), plan = T.roundPlan(p);
  print(`${plan.length} tasks`);
  [0, 1, 9, 10, 11, 12, 13, 18, 19, 20, 75].forEach(i => print(JSON.stringify(plan[i]).slice(0, 260)));
  const band = plan.find(t => t.cw && t.cw.nRow === 3);
  print(JSON.stringify(band.cw.segs.map(s => [s.label, s.to - s.from, s.rle.slice(0, 6)])));
}
