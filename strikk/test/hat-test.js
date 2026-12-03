/* The hat (motor.js lue): every variant passes every check, the typical AI draft is caught, the round plan agrees with
 * the simulator, and specs and orders for hats are read right. JavaScriptCore, like the other engine tests:
 *   cd strikk && $JSC -e "load('assets/motor.js')" test/hat-test.js [-- show]
 */
const T = this.TellaMotor;
let fails = 0, passes = 0;
const ok = (cond, msg) => { if (cond) passes++; else { fails++; if (fails < 40) print('FAIL ' + msg); } };

function checkPlan(p, label) {
  const plan = T.roundPlan(p), k = p.counts;
  const m = new T.Machine();
  p.sections.forEach(sec => sec.steps.forEach(x => { m.step = x.id; x.ops.forEach(o => m.run(o, x.phase)); }));
  ['bremm', 'lue', 'krone'].forEach(phase => {
    const n = plan.filter(t => t.kind === 'round' && t.phase === phase).length, want = m.pieces.kropp.rows[phase] || 0;
    ok(n === want, `${label}: ${phase} has ${n} rounds, the simulator ${want}`);
  });
  p.sections.forEach(sec => sec.steps.forEach(x => {
    if (!x.claim) return;
    const last = plan.filter(t => t.step === x.id).pop();
    ok(last && (x.claim.off ? last.off : last.sts === x.claim.total), `${label}: step ${x.id} ends on ${last && last.sts}, claims ${x.claim.total}`);
  }));
  ok(plan[0].title === 'Legg opp' && plan[plan.length - 1].kind === 'action', `${label}: starts with the cast-on, ends with an action`);
  ok(plan.filter(t => t.off).length === 1 && plan.find(t => t.off).title === 'Trekk sammen toppen', `${label}: one gather`);
  ok(plan.filter(t => t.title === 'Fellingsomgang').length === k.slow + k.fast, `${label}: decrease rounds`);
  // Every decrease round reads in numbers that add up: S × (q − 2 + 2) stitches before, S fewer after.
  plan.filter(t => t.title === 'Fellingsomgang').forEach(t => {
    const mm = t.text.match(/Strikk (\d+) m, strikk 2 m rett sammen\*, gjenta fra \* til \* (\d+) ganger = (\d+) m/);
    ok(mm && (+mm[1] + 2) * +mm[2] - +mm[2] === +mm[3] && +mm[3] === t.sts, `${label}: decrease round text ${t.text}`);
  });
  ok(plan.every((t, i) => t.i === i && t.title && t.text && t.part && t.ofStep), `${label}: task fields`);
  if (p.colorwork) {
    const band = plan.filter(t => t.cw);
    ok(band.length === p.colorwork.H, `${label}: band rounds`);
    ok(band[0].cw.d === p.colorwork.H - 1 && band[band.length - 1].cw.d === 0, `${label}: the band is knitted from its bottom round up`);
    band.forEach(t => {
      const n = t.cw.segs.reduce((a, s) => a + (s.to - s.from), 0);
      if (n !== t.sts) ok(false, `${label}: band round ${t.cw.r} covers ${n} of ${t.sts}`);
      ok(t.cw.segs.every(s => !/stykket/.test(s.label)), `${label}: a hat has a front and a back, not pieces`);
    });
  }
  return plan;
}

let combos = 0;
T.HAT_SIZE_ORDER.forEach(size => T.HAT_FIT_ORDER.forEach(fit => T.YARN_ORDER.forEach(yarn => ['2x2', '1x1'].forEach(rib =>
  ['enkel', 'brett'].forEach(brim => [true, false].forEach(pompom => {
    combos++;
    const label = `${size}/${fit}/${yarn}/${rib}/${brim}/${pompom ? 'dusk' : '-'}`;
    const p = T.lue({ garment: 'lue', size, fit, yarn, rib, brim, pompom });
    const r = T.maskekontroll(p);
    ok(r.ok && r.total === T.HAT_CHECKS.length, `${label}: ${r.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
    ok(p.counts.N % p.counts.S === 0 && p.counts.N % p.order.R === 0 && p.counts.N % 4 === 0, `${label}: N ${p.counts.N} fits sections, rib and the band`);
    ok(Math.abs(p.finished.height - p.order.height) <= 1.5, `${label}: height ${p.finished.height} vs ${p.order.height}`);
    if (pompom) ok(p.sections.some(sec => sec.steps.some(x => x.title === 'Dusken')), `${label}: the pompom step`);
    ok(T.build({ garment: 'lue', size, fit, yarn, rib, brim, pompom }).counts.N === p.counts.N, `${label}: build() picks the hat`);
    checkPlan(p, label);
    const d = T.maskekontroll(T.aiDraft(p));
    const failed = d.results.filter(x => !x.ok).map(x => x.id);
    // Two stitches too many still fit a 1x1 rib; the count and the crown sections catch it there.
    ['trinn', 'fellinger', 'topp', 'avslutning'].concat(rib === '2x2' ? ['vrangbord'] : []).forEach(id => ok(failed.indexOf(id) >= 0, `${label}: the draft should fail ${id}, failed ${failed}`));
  }))))));
// The pompom takes yarn.
const plainHat = T.lue({ garment: 'lue', size: 'M' }), pomHat = T.lue({ garment: 'lue', size: 'M', pompom: true });
ok(pomHat.materials.metres > plainHat.materials.metres, `pompom yarn ${pomHat.materials.metres} vs ${plainHat.materials.metres}`);

// Colourwork hats from specs, with a name, as the AI writes them.
const spec = {
  garment: 'lue', size: 'barn', fit: 'normal', yarn: 'sport', rib: '2x2', brim: 'brett', pompom: true, head_adj_cm: 0, height_adj_cm: 0,
  palette: [{ key: 'a', name: 'rød', hex: '#b3302b' }, { key: 'b', name: 'hvit', hex: '#f4f1ea' }], main_color: 'a',
  // The name sits on motif rows 2–8, so those rows use the name colour at least every 8 stitches.
  band: { motif: ['b.b.b.', '......', '.b..b.', 'bb..bb', '.b..b.', 'b.bb.b', '.b..b.', 'bb..bb', '.b..b.', '......', 'b.b.b.'], sleeves: false,
    name: { text: 'INGRID', color: 'b', technique: 'innstrikket' } },
};
['baby', 'barn', 'S', 'M', 'L', 'XL'].forEach(size => ['tynt', 'sport', 'dk'].forEach(yarn => {
  const sp = JSON.parse(JSON.stringify(spec)); sp.size = size; sp.yarn = yarn;
  if (size === 'baby') sp.band.name.text = 'ELI';
  const ev = T.evaluateSpec(sp);
  ok(ev.ok && ev.kind === 'lue' && ev.total === T.HAT_CHECKS.length, `cw ${size}/${yarn}: ${ev.issues.map(i => i.check + ': ' + i.msg).join(' | ')}`);
  ok(ev.preview && ev.preview.length === 11 && ev.preview[0].length === ev.counts.N / 2, `cw ${size}/${yarn}: a front preview`);
  const p = T.build(T.fromSpec(sp).input);
  checkPlan(p, `cw ${size}/${yarn}`);
  const name = T.roundPlan(p).filter(t => t.cw && t.cw.nRow != null);
  ok(name.length === 7 && name[0].cw.nRow === 6 && name[6].cw.nRow === 0, `cw ${size}/${yarn}: the name's bottom row is knitted first`);
}));
// A wide name on a baby hat is caught.
const wide = JSON.parse(JSON.stringify(spec)); wide.size = 'baby'; wide.yarn = 'dk'; wide.band.name.text = 'KRISTOFFER';
ok(T.evaluateSpec(wide).failed.indexOf('navn') >= 0, 'a long name on a baby hat is caught');
// Bad specs: a sweater size on a hat, an unknown garment, an unknown brim.
ok(T.evaluateSpec(Object.assign({}, spec, { size: '3XL' })).stage === 'spec', 'a sweater size on a hat is refused');
ok(T.evaluateSpec(Object.assign({}, spec, { garment: 'vott' })).stage === 'spec', 'an unknown garment is refused');
ok(T.evaluateSpec(Object.assign({}, spec, { brim: 'tredobbel' })).stage === 'spec', 'an unknown brim is refused');
// Sweaters are untouched: no garment means a sweater.
const sw = T.build({ size: 'M' });
ok(sw.kind === 'raglan' && T.maskekontroll(sw).total === T.CHECKS.length && T.engineOf({ size: 'M' }) === T.ENGINE, 'sweaters by default');
ok(T.engineOf({ garment: 'lue' }) === T.LUE_ENGINE, 'the hat has its own engine version');

// The order reader.
const r1 = T.readOrder('En lue til Ingrid på 5 år, gjerne med dusk og dobbel bremm');
ok(r1.spec.garment === 'lue' && r1.spec.size === 'barn' && r1.spec.pompom && r1.spec.brim === 'brett' && r1.unsupported.length === 0, 'order 1: ' + JSON.stringify(r1));
const r2 = T.readOrder('Tettsittende topplue i str. L, tykt garn');
ok(r2.spec.garment === 'lue' && r2.spec.size === 'L' && r2.spec.fit === 'tett' && r2.spec.yarn === 'tykt', 'order 2: ' + JSON.stringify(r2));
const r3 = T.readOrder('Lue til en baby på 8 mnd');
ok(r3.spec.size === 'baby', 'order 3: ' + JSON.stringify(r3));
const r4 = T.readOrder('En genser og en lue');
ok(r4.spec.garment === 'lue', 'a hat in the order wins over the sweater for now');
const r5 = T.readOrder('Votter til meg');
ok(!r5.spec.garment && r5.unsupported.indexOf('votter') >= 0, 'mittens are not yet');

print(`hats: ${combos} variants + 18 colourwork hats`);
print(`${passes} passed, ${fails} failed`);

if (typeof arguments !== 'undefined' && arguments.indexOf('show') >= 0) {
  const p = T.build(T.fromSpec(spec).input), r = T.maskekontroll(p);
  print(JSON.stringify(p.counts), JSON.stringify(p.finished), r.passed + '/' + r.total);
  p.sections.forEach((sec, si) => { print(`${si + 1}. ${sec.title}`); sec.steps.forEach((x, i) => print(`  ${si + 1}.${i + 1} ${x.text}`)); });
  print(JSON.stringify(p.materials));
  r.results.forEach(x => print(`${x.ok ? '✓' : '✗'} ${x.label}${x.note ? ' — ' + x.note : ''}`));
}
