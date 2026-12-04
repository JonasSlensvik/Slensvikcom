/* Mittens (motor.js votter): every variant passes every check, the typical AI draft is caught, the round plan agrees
 * with the simulator piece by piece, and specs and orders for mittens are read right. JavaScriptCore:
 *   cd strikk && $JSC -e "load('assets/motor.js')" test/mitten-test.js [-- show]
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; if (fails < 40) print('FAIL ' + msg); } };

function checkPlan(p, label) {
  const plan = T.roundPlan(p), k = p.counts;
  const m = new T.Machine();
  p.sections.forEach(sec => sec.steps.forEach(x => { m.step = x.id; x.ops.forEach(o => m.run(o, x.phase)); }));
  [['vottH', 'mansjett'], ['vottH', 'hand'], ['vottH', 'topp'], ['tommelH', 'tommel'], ['vottV', 'mansjett'], ['vottV', 'hand'], ['vottV', 'topp'], ['tommelV', 'tommel']].forEach(([piece, phase]) => {
    const n = plan.filter(t => t.kind === 'round' && t.piece === piece && t.phase === phase).length, want = m.pieces[piece].rows[phase] || 0;
    ok(n === want, `${label}: ${piece}/${phase} has ${n} rounds, the simulator ${want}`);
  });
  p.sections.forEach(sec => sec.steps.forEach(x => {
    if (!x.claim) return;
    const last = plan.filter(t => t.step === x.id).pop();
    ok(last && (x.claim.off ? last.off : last.sts === x.claim.total), `${label}: step ${x.id} ends on ${last && last.sts}, claims ${x.claim.total}`);
  }));
  ok(plan[0].title === 'Legg opp' && plan[plan.length - 1].kind === 'action', `${label}: starts with the cast-on, ends with an action`);
  ok(plan.filter(t => t.off).length === 4, `${label}: two tops and two thumbs gathered`);
  ok(plan.filter(t => t.title === 'Tommelåpning').length === 2 && plan.filter(t => t.title === 'Tommelen på pinnene').length === 2, `${label}: two openings, two thumbs`);
  // The order: right mitten, its thumb, left mitten, its thumb.
  const seq = []; plan.forEach(t => { if (seq[seq.length - 1] !== t.piece) seq.push(t.piece); });
  ok(seq.slice(0, 4).join() === 'vottH,tommelH,vottV,tommelV', `${label}: knitting order ${seq}`);
  ok(plan.every(t => t.phase === 'ferdig' || /^(Høyre|Venstre) vott, /.test(t.part)), `${label}: each task says which mitten`);
  // Every top decrease round reads in numbers that add up.
  plan.filter(t => t.title === 'Fellingsomgang' && /^vott/.test(t.piece)).forEach(t => {
    const mm = t.text.match(/strikk 1 m, 2 m vridd rett sammen, strikk (\d+) m, 2 m rett sammen, strikk 1 m = (\d+) m/);
    ok(mm && 2 * (+mm[1] + 4) === +mm[2] && +mm[2] === t.sts, `${label}: top decrease text ${t.text}`);
  });
  ok(plan.every((t, i) => t.i === i && t.title && t.text && t.part && t.ofStep), `${label}: task fields`);
  if (p.colorwork) {
    const band = plan.filter(t => t.cw);
    ok(band.length === 2 * p.colorwork.H, `${label}: band rounds on both mittens`);
    band.forEach(t => {
      const n = t.cw.segs.reduce((a, s) => a + (s.to - s.from), 0);
      if (n !== t.sts) ok(false, `${label}: band round ${t.cw.r} covers ${n} of ${t.sts}`);
      ok(t.cw.segs[1].label === 'Håndryggen' && t.cw.segs[t.cw.segs.length - 1].label === 'Håndflaten', `${label}: a mitten's band runs over the back of the hand, then the palm`);
    });
  }
  return plan;
}

let combos = 0;
T.MITT_SIZE_ORDER.forEach(size => T.MITT_FIT_ORDER.forEach(fit => T.YARN_ORDER.forEach(yarn => ['2x2', '1x1'].forEach(rib => ['kort', 'lang'].forEach(cuff => {
  combos++;
  const label = `${size}/${fit}/${yarn}/${rib}/${cuff}`;
  const p = T.votter({ garment: 'votter', size, fit, yarn, rib, cuff });
  const r = T.maskekontroll(p);
  ok(r.ok && r.total === T.MITT_CHECKS.length, `${label}: ${r.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  const k = p.counts;
  ok(k.n % 4 === 0 && k.n % p.order.R === 0 && k.T >= 4 && k.T <= k.half - 4, `${label}: n ${k.n}, thumb opening ${k.T}`);
  ok(T.build({ garment: 'votter', size, fit, yarn, rib, cuff }).kind === 'votter' && T.engineOf({ garment: 'votter' }) === T.VOTT_ENGINE, `${label}: build() picks the mittens`);
  if (cuff === 'lang') ok(p.counts.cuffRows > T.votter({ garment: 'votter', size, fit, yarn, rib }).counts.cuffRows, `${label}: the long cuff is longer`);
  checkPlan(p, label);
  const d = T.maskekontroll(T.aiDraft(p)), failed = d.results.filter(x => !x.ok).map(x => x.id);
  ['trinn', 'lengde', 'par'].forEach(id => ok(failed.indexOf(id) >= 0, `${label}: the draft should fail ${id}, failed ${failed}`));
  ok(d.issues.some(i => /to høyre votter/.test(i.msg)), `${label}: the draft's two right mittens are named`);
})))));

// Colourwork mittens from specs, with initials on the back of the hand.
const spec = {
  garment: 'votter', size: 'M', fit: 'normal', yarn: 'tynt', rib: '2x2', cuff: 'lang', hand_adj_cm: 0, length_adj_cm: 0,
  palette: [{ key: 'a', name: 'marineblå', hex: '#1f2f4f' }, { key: 'b', name: 'hvit', hex: '#f4f1ea' }], main_color: 'a',
  band: { motif: ['b.b.b.', '......', '.b..b.', 'bb..bb', '.b..b.', 'b.bb.b', '.b..b.', 'bb..bb', '.b..b.', '......', 'b.b.b.'], sleeves: false,
    name: { text: 'JS', color: 'b', technique: 'innstrikket' } },
};
['S', 'M', 'L', 'XL'].forEach(size => ['tynt', 'sport'].forEach(yarn => {
  const sp = JSON.parse(JSON.stringify(spec)); sp.size = size; sp.yarn = yarn;
  const ev = T.evaluateSpec(sp);
  ok(ev.ok && ev.kind === 'votter' && ev.total === T.MITT_CHECKS.length, `cw ${size}/${yarn}: ${ev.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  ok(ev.preview && ev.preview.length === 11 && ev.preview[0].length === ev.counts.n / 2, `cw ${size}/${yarn}: the back of the hand as a preview`);
  const p = T.build(T.fromSpec(sp).input);
  checkPlan(p, `cw ${size}/${yarn}`);
  // The band sits above the thumb opening on both mittens.
  const plan = T.roundPlan(p), first = plan.findIndex(t => t.cw), open = plan.findIndex(t => t.title === 'Tommelåpning');
  ok(first > open, `cw ${size}/${yarn}: the band comes after the thumb opening`);
}));
// Three letters don't fit the back of a hand in dk; the engine says so.
const wide = JSON.parse(JSON.stringify(spec)); wide.yarn = 'dk'; wide.band.name.text = 'ANNA';
ok(T.evaluateSpec(wide).failed.indexOf('navn') >= 0, 'a long name on a mitten is caught');
// Bad specs: a hat size on mittens, an unknown cuff.
ok(T.evaluateSpec(Object.assign({}, spec, { size: 'baby' })).stage === 'spec', 'a hat size on mittens is refused');
ok(T.evaluateSpec(Object.assign({}, spec, { cuff: 'ekstra' })).stage === 'spec', 'an unknown cuff is refused');
// The other garments are untouched.
ok(T.build({ size: 'M' }).kind === 'raglan' && T.build({ garment: 'lue' }).kind === 'lue', 'sweaters and hats as before');

// The order reader.
const r1 = T.readOrder('Votter til Ola på 3 år, med lang mansjett');
ok(r1.spec.garment === 'votter' && r1.spec.size === 'barn2' && r1.spec.cuff === 'lang' && r1.unsupported.length === 0, 'order 1: ' + JSON.stringify(r1));
const r2 = T.readOrder('Tykke tommelvotter til pappa');
ok(r2.spec.garment === 'votter' && r2.spec.size === 'L' && r2.spec.yarn === 'tykt', 'order 2: ' + JSON.stringify(r2));
const r3 = T.readOrder('Selbuvotter i str. S, tynt garn');
ok(r3.spec.garment === 'votter' && r3.spec.size === 'S' && r3.spec.yarn === 'tynt', 'order 3: ' + JSON.stringify(r3));
const r4 = T.readOrder('Hansker til meg');
ok(!r4.spec.garment && r4.unsupported.indexOf('hansker') >= 0, 'gloves are not yet');

print(`mittens: ${combos} variants + 8 colourwork pairs`);
print(`${passes} passed, ${fails} failed`);

if (typeof arguments !== 'undefined' && arguments.indexOf('show') >= 0) {
  const p = T.build(T.fromSpec(spec).input), r = T.maskekontroll(p);
  print(JSON.stringify(p.counts), JSON.stringify(p.finished), r.passed + '/' + r.total);
  p.sections.forEach((sec, si) => { print(`${si + 1}. ${sec.title}`); sec.steps.forEach((x, i) => print(`  ${si + 1}.${i + 1} ${x.text}`)); });
  print(JSON.stringify(p.materials));
}
